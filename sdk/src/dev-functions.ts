// Local Andromedus Phase 2 backend function runtime, TypeScript transpiler/stager,
// transactional mutation engine, HTTP router dispatcher, cron runner, and hot-reload watcher.

import { createHash, createHmac, randomUUID, timingSafeEqual, webcrypto } from "node:crypto";
import type { DirectGrant } from "./session-codec.js";
import {
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  watch,
  writeFileSync,
  type FSWatcher,
} from "node:fs";
import { createRequire } from "node:module";
import { dirname, isAbsolute, join, posix, relative, resolve, sep } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { canResolveProjectSdk, discoverFunctionFiles, runCodegen, type DiscoveredFunctionFiles } from "./codegen.js";
import {
  compareSortValues,
  computeJsAggregate,
  getFieldPath,
  isReadOnlyAppSql,
  matchesFilterExpr,
  matchesWhere,
  type AppQueryPlan,
  type DevStorage,
} from "./dev-storage.js";
import {
  createFilterBuilder,
  createIndexRangeBuilder,
  createSearchQueryBuilder,
  getFunctionPath, readSnapshot,
  isAppError,
  isCronRegistry,
  isHttpRouter,
  isRegisteredFunction,
  isRegisteredQueue,
  isRegisteredWorkflow,
  type ActionCtx,
  type AggregateResult,
  type AggregateSpec,
  type CronJobSpec,
  type CronRegistry,
  type CronScheduleSpec,
  type DatabaseReader,
  type DatabaseWriter,
  type FilterBuilder,
  type FilterExpression,
  type FunctionKind,
  type FunctionLiveCtx,
  type FunctionQueuesCtx,
  type FunctionReference,
  type FunctionSchedulerCtx,
  type FunctionStateCtx,
  type FunctionStorageActionCtx,
  type FunctionStorageReader,
  type FunctionStorageWriter,
  type FunctionVisibility,
  type FunctionWorkflowsCtx,
  type HttpActionCtx,
  type HttpMethod,
  type HttpRouter,
  type IndexRangeBuilder,
  type MutationCtx,
  type PaginateOptions,
  type PaginateResult,
  type QueryCtx,
  type QueueMessage,
  type RegisteredFunction,
  type RegisteredQueue,
  type RegisteredWorkflow,
  type SearchQueryBuilder,
  type TableQueryBuilder,
  type WorkflowRunCtx,
  type WorkflowStepCtx,
} from "./functions.js";
import {
  ReactivityEngine,
  ROW_DIFF_EVENT,
  TABLE_TOPIC_PREFIX,
  canonicalizeArgsKey,
  type QueryOrder,
  type QueryReactivitySpec,
  type ReadDependency,
  type ReactivityEngineStats,
  type ReactivityMode,
  type RegisterSubscriptionInput,
  type RowChange,
} from "./reactivity.js";
import {
  isSchemaDefinition,
  validateTableName,
  type SchemaDefinition,
  type SchemaSnapshot,
} from "./schema.js";
import type { FetchLike } from "./server.js";
import {
  AndromedusError,
  errorCodeToStatus,
  type BackoffStrategy,
  type InvalidateResult,
  type LiveErrorCode,
  type LivePresencePeer,
  type LiveRoutingOptions,
  type LiveUser,
  type PublishInput,
  type PublishResult,
  type ScheduleOptions,
  type ScheduledJob,
  type StorageFileMetadata,
  type VectorSearchHit,
  type VectorSearchOptions,
  type WorkflowExternalDispatchResult,
  type WorkflowExternalStepOptions,
} from "./types.js";
import { validateArgs, validateReturn } from "./values.js";

const MAX_EXECUTION_LOGS = 500;
const DEFAULT_WATCH_DEBOUNCE_MS = 120;
const STAGED_SOURCE_EXTS = [".ts", ".tsx", ".js", ".mjs"] as const;
const APP_ERROR_MAX_MESSAGE = 1024;
const APP_ERROR_MAX_DATA_BYTES = 8192;
const APP_ERROR_CODES = new Set<LiveErrorCode>([
  "invalid",
  "unauthorized",
  "forbidden",
  "not_found",
  "conflict",
  "limit_exceeded",
  "payload_too_large",
  "unavailable",
]);

export interface NormalizedFunctionError {
  code: LiveErrorCode;
  status: number;
  message: string;
  details?: unknown;
}

/**
 * Canonical serialization for errors thrown by backend functions (queries, mutations,
 * actions, HTTP actions). Matches `hosted-functions.ts` `toAppLiveError` semantics so
 * `AppError` preserves its `code`, HTTP `status`, `message`, and `details: { data }`
 * across HTTP, WS RPC, and `watchQuery`.
 */
export function normalizeFunctionError(err: unknown): NormalizedFunctionError {
  if (err instanceof AndromedusError) {
    return {
      code: err.code,
      status: err.status || errorCodeToStatus(err.code) || 400,
      message: err.message,
      ...(err.details !== undefined ? { details: err.details } : {}),
    };
  }
  if (
    typeof err === "object" &&
    err !== null &&
    (err as { name?: unknown }).name === "AndromedusError" &&
    typeof (err as { code?: unknown }).code === "string"
  ) {
    const e = err as { code: LiveErrorCode; status?: number; message?: unknown; details?: unknown };
    const code = e.code;
    const status = typeof e.status === "number" && e.status > 0 ? e.status : errorCodeToStatus(code) || 400;
    const message = typeof e.message === "string" && e.message.length > 0 ? e.message : "Backend error";
    return {
      code,
      status,
      message,
      ...(e.details !== undefined ? { details: e.details } : {}),
    };
  }
  if (isAppError(err)) {
    const rawMsg = typeof err.message === "string" && err.message.length > 0 ? err.message : "Application error";
    const message = rawMsg.slice(0, APP_ERROR_MAX_MESSAGE);
    const code: LiveErrorCode =
      typeof err.code === "string" && APP_ERROR_CODES.has(err.code as LiveErrorCode)
        ? (err.code as LiveErrorCode)
        : "invalid";
    const status = errorCodeToStatus(code) || 400;
    let details: Record<string, unknown> | undefined;
    if (err.data !== undefined) {
      try {
        const serialized = JSON.stringify(err.data);
        if (serialized !== undefined && Buffer.byteLength(serialized, "utf8") <= APP_ERROR_MAX_DATA_BYTES) {
          details = { data: JSON.parse(serialized) };
        }
      } catch {
        // Drop unserializable data cleanly
      }
    }
    return {
      code,
      status,
      message,
      ...(details !== undefined ? { details } : {}),
    };
  }
  return {
    code: "internal",
    status: 500,
    message: err instanceof Error ? err.message : "Backend function execution failed.",
  };
}

// ---------------------------------------------------------------------------
// Public interfaces
// ---------------------------------------------------------------------------

export interface BackendLiveBridge {
  runCompute?(path: string, args: unknown, userId: string | null, signal: AbortSignal): Promise<unknown>;
  publish(topic: string, input: PublishInput<any>, opts?: LiveRoutingOptions): Promise<PublishResult>;
  invalidate(topics: string | string[], opts?: LiveRoutingOptions): Promise<InvalidateResult>;
  presence(topic: string, opts?: LiveRoutingOptions): Promise<LivePresencePeer<any>[]>;
  state: FunctionStateCtx;
  scheduleJob(input: {
    name: string;
    payload: unknown;
    runAt?: number;
    delayMs?: number;
    intervalMs?: number;
    cron?: string;
    id?: string;
    opts?: ScheduleOptions;
  }): Promise<ScheduledJob>;
  cancelJob(id: string, opts?: LiveRoutingOptions): Promise<{ canceled: boolean }>;
  queues: FunctionQueuesCtx;
  workflows: FunctionWorkflowsCtx;
  storage?: FunctionStorageActionCtx;
  dispatchExternal?: (
    workflowId: string,
    stepName: string,
    opts: WorkflowExternalStepOptions,
  ) => Promise<WorkflowExternalDispatchResult>;
}

export interface BackendFunctionManifestEntry {
  computeCpuMs?: number;
  edgeCache?: { readonly ttlSec: number; readonly swrSec?: number };
  path: string;
  module: string;
  name: string;
  kind: FunctionKind;
  visibility: FunctionVisibility;
  argsSchema: Record<string, unknown>;
  returnsSchema?: Record<string, unknown>;
}

export interface BackendHttpRouteManifestEntry {
  method: HttpMethod;
  path?: string;
  pathPrefix?: string;
}

export interface BackendCronManifestEntry {
  name: string;
  schedule: CronScheduleSpec;
  functionPath: string;
  args: Record<string, unknown>;
}

export interface BackendQueueManifestEntry {
  name: string;
  path: string;
  maxRetries?: number;
  maxBatchSize?: number;
  backoff?: BackoffStrategy;
  deadLetterQueue?: string;
}

export interface BackendWorkflowManifestEntry {
  name: string;
  path: string;
  argsSchema: Record<string, unknown>;
  returnsSchema?: Record<string, unknown>;
}

export interface BackendManifest {
  version: string;
  reloadedAt: number;
  functionsDir: string;
  hasSchema: boolean;
  tables: string[];
  queries: BackendFunctionManifestEntry[];
  mutations: BackendFunctionManifestEntry[];
  actions: BackendFunctionManifestEntry[];
  httpRoutes: BackendHttpRouteManifestEntry[];
  crons: BackendCronManifestEntry[];
  queues: BackendQueueManifestEntry[];
  workflows: BackendWorkflowManifestEntry[];
  errors: Array<{ file: string; message: string }>;
}

export interface BackendExecutionLogEntry {
  id: string;
  ts: number;
  kind: "query" | "mutation" | "action" | "httpAction" | "cron" | "queue" | "workflow";
  path: string;
  visibility?: FunctionVisibility;
  userId: string | null;
  durationMs: number;
  ok: boolean;
  error?: string;
  errorCode?: string;
  tables?: string[];
}

export interface BackendLogsFilter {
  limit?: number;
  kind?: BackendExecutionLogEntry["kind"];
  path?: string;
  onlyErrors?: boolean;
}

export interface BackendReloadInfo {
  manifest: BackendManifest;
  changedFiles: string[];
}

export interface BackendRuntimeOptions {
  cwd: string;
  functionsDir: string;
  storage: DevStorage;
  env?: Record<string, string | undefined>;
  liveBridge: BackendLiveBridge;
  sessionIdentity?: { projectId: string; signingSecret: string };
  watch?: boolean;
  onReload?: (info: BackendReloadInfo) => void;
  fetch?: FetchLike;
  moduleAliases?: Record<string, string>;
  debounceMs?: number;
}

export function queryPrincipal(user: LiveUser | null): string {
  return user ? createHash("sha256").update(canonicalizeArgsKey(user)).digest("hex") : "anonymous";
}

export interface FunctionCallOptions {
  user?: LiveUser | null;
  allowInternal?: boolean;
}

export interface BackendQueryResult<T = unknown> {
  value: T;
  tables: string[];
  reactivity: QueryReactivitySpec;
  durationMs: number;
}

export interface BackendMutationResult<T = unknown> {
  value: T;
  invalidatedTables: string[];
  commitSeq: number;
  deltaCount: number;
  invalidationCount: number;
  durationMs: number;
}

export interface BackendActionResult<T = unknown> {
  value: T;
  durationMs: number;
}

export interface BackendCdcIngestInput {
  changes: readonly RowChange[];
  source?: string;
  cursor?: string | null;
  idempotencyKey?: string | null;
}

export interface BackendCdcIngestResult {
  accepted: number;
  deduplicated: boolean;
  commitSeq: number;
  matchedSubscriptions: number;
  deltaCount: number;
  invalidationCount: number;
}

export interface InMemoryBackendRegistration {
  schema?: SchemaDefinition<any>;
  http?: HttpRouter;
  crons?: CronRegistry;
  modules?: Record<string, Record<string, unknown>>;
}

export interface ComputeTarget {
  moduleUrl: string;
  exportName: string;
  cpuMs: number;
  revision: string;
}

export interface StageAndLoadResult {
  computeTargets: Map<string, ComputeTarget>;
  revDir: string;
  sharedFiles: Set<string>;
  discovered: DiscoveredFunctionFiles;
  schema: SchemaDefinition<any> | null;
  httpRouter: HttpRouter | null;
  cronRegistry: CronRegistry | null;
  functions: Map<string, RegisteredFunction<any, any, any, any>>;
  queues: Map<string, { path: string; name: string; def: RegisteredQueue<any> }>;
  workflows: Map<string, { path: string; name: string; def: RegisteredWorkflow<any, any> }>;
  errors: Array<{ file: string; message: string }>;
}

// ---------------------------------------------------------------------------
// TypeScript transpilation & import rewriting (zero runtime deps)
// ---------------------------------------------------------------------------

interface BunTranspilerLike {
  transformSync(code: string): string;
}

interface TypeScriptLike {
  ModuleKind: { ESNext: number };
  ScriptTarget: { ES2022: number };
  JsxEmit: { ReactJSX: number };
  transpileModule(
    input: string,
    opts: { compilerOptions: Record<string, unknown> },
  ): { outputText: string };
}

let cachedTsCompiler: TypeScriptLike | null | undefined;

function getOptionalTypeScript(): TypeScriptLike | null {
  if (cachedTsCompiler !== undefined) return cachedTsCompiler;
  try {
    const req = createRequire(import.meta.url);
    const ts = req("typescript") as TypeScriptLike;
    if (ts && typeof ts.transpileModule === "function") {
      cachedTsCompiler = ts;
      return ts;
    }
  } catch {
    // TypeScript not installed in runtime environment
  }
  cachedTsCompiler = null;
  return null;
}

// Cache only transformed source. Imports still resolve against this revision,
// so edits to a helper cannot leave an old module graph in use.
const transforms = new Map<string, ReturnType<typeof transpileSourceFile>>();
function transformCached(raw: string, file: string) {
  if (raw.length > 131072) return transpileSourceFile(raw, file);
  const key = createHash("sha256").update(file).update("\0").update(raw).digest("hex");
  const prior = transforms.get(key);
  if (prior) {
    transforms.delete(key);
    transforms.set(key, prior);
    return prior;
  }
  const result = transpileSourceFile(raw, file);
  if (result.code.length <= 131072) {
    if (transforms.size >= 128) transforms.delete(transforms.keys().next().value!);
    transforms.set(key, result);
  }
  return result;
}

function transpileSourceFile(
  code: string,
  relPosix: string,
): { code: string; outExt: ".mjs" | ".ts" } {
  const isTsx = relPosix.endsWith(".tsx");
  const isTs = relPosix.endsWith(".ts");

  if (!isTs && !isTsx) {
    return { code, outExt: ".mjs" };
  }

  const bunCtor = (
    globalThis as {
      Bun?: { Transpiler?: new (opts: { loader: "ts" | "tsx" }) => BunTranspilerLike };
    }
  ).Bun?.Transpiler;

  if (typeof bunCtor === "function") {
    const transpiler = new bunCtor({ loader: isTsx ? "tsx" : "ts" });
    return { code: transpiler.transformSync(code), outExt: ".mjs" };
  }

  const ts = getOptionalTypeScript();
  if (ts) {
    const result = ts.transpileModule(code, {
      compilerOptions: {
        module: ts.ModuleKind.ESNext,
        target: ts.ScriptTarget.ES2022,
        jsx: ts.JsxEmit.ReactJSX,
        isolatedModules: true,
        esModuleInterop: true,
      },
    });
    return { code: result.outputText, outExt: ".mjs" };
  }

  // Node 22.18+ native type-stripping fallback
  return { code, outExt: ".ts" };
}

function stripExt(relPosix: string): string {
  for (const ext of STAGED_SOURCE_EXTS) {
    if (relPosix.endsWith(ext)) return relPosix.slice(0, -ext.length);
  }
  return relPosix;
}

export function collectAllStageFiles(functionsDir: string): string[] {
  const root = resolve(functionsDir);
  if (!existsSync(root)) return [];
  const files: string[] = [];

  const walk = (absDir: string, relPrefix: string) => {
    const entries = readdirSync(absDir, { withFileTypes: true }).sort((a, b) =>
      a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
    );
    for (const entry of entries) {
      if (entry.name.startsWith(".")) continue;
      if (entry.isDirectory()) {
        if (entry.name === "node_modules") continue;
        const nextRel = relPrefix ? posix.join(relPrefix, entry.name) : entry.name;
        walk(join(absDir, entry.name), nextRel);
        continue;
      }
      if (!entry.isFile()) continue;
      if (
        entry.name.endsWith(".d.ts") ||
        entry.name.endsWith(".d.mts") ||
        /\.test\.[^.]+$/i.test(entry.name) ||
        /\.spec\.[^.]+$/i.test(entry.name)
      ) {
        continue;
      }
      if (!STAGED_SOURCE_EXTS.some((ext) => entry.name.endsWith(ext))) continue;
      files.push(relPrefix ? posix.join(relPrefix, entry.name) : entry.name);
    }
  };

  walk(root, "");
  return files;
}

function rewriteImportSpecifiers(
  code: string,
  sourceRel: string,
  currentStagedRel: string,
  resolveModule: (path: string) => string | undefined,
  aliases: Record<string, string>,
): string {
  const currentDir = posix.dirname(currentStagedRel);

  const resolveSpecifier = (spec: string): string => {
    if (Object.prototype.hasOwnProperty.call(aliases, spec)) {
      return aliases[spec]!;
    }
    if (!spec.startsWith("./") && !spec.startsWith("../")) {
      return spec;
    }

    const joined = posix.join(posix.dirname(sourceRel), spec);
    const target = resolveModule(joined);
    if (!target) return spec;
    const rel = posix.relative(currentDir, target);
    return rel.startsWith("../") ? rel : `./${rel}`;
  };

  // 1. `from "..."` / `from '...'`
  let out = code.replace(
    /(\bfrom\s*)(["'])([^"']+)\2/g,
    (_m, prefix: string, quote: string, spec: string) =>
      `${prefix}${quote}${resolveSpecifier(spec)}${quote}`,
  );

  // 2. Side-effect `import "..."` / `import '...'`
  out = out.replace(
    /(\bimport\s*)(["'])([^"']+)\2/g,
    (_m, prefix: string, quote: string, spec: string) =>
      `${prefix}${quote}${resolveSpecifier(spec)}${quote}`,
  );

  // 3. Dynamic `import("...")` / `import('...')`
  out = out.replace(
    /(\bimport\s*\(\s*)(["'])([^"']+)\2(\s*\))/g,
    (_m, prefix: string, quote: string, spec: string, suffix: string) =>
      `${prefix}${quote}${resolveSpecifier(spec)}${quote}${suffix}`,
  );

  return out;
}

let cachedServerExportsFunctions: boolean | null = null;

async function buildDefaultModuleAliases(
  cwd: string,
  revDir: string,
  explicitAliases?: Record<string, string>,
): Promise<Record<string, string>> {
  const aliases: Record<string, string> = {};

  if (!canResolveProjectSdk(cwd, ["andromedus/schema", "andromedus/values", "andromedus/server"])) {
    const thisFile = fileURLToPath(import.meta.url);
    const sdkDir = dirname(thisFile);
    const sdkExt = thisFile.endsWith(".ts") ? ".ts" : ".js";

    const schemaPath = join(sdkDir, `schema${sdkExt}`);
    aliases["andromedus/sessions"] = pathToFileURL(join(sdkDir, `sessions${sdkExt}`)).href;
    const accessPath = join(sdkDir, `access${sdkExt}`);
    if (existsSync(accessPath)) aliases["andromedus/access"] = pathToFileURL(accessPath).href;
    const valuesPath = join(sdkDir, `values${sdkExt}`);
    const functionsPath = join(sdkDir, `functions${sdkExt}`);
    const serverPath = join(sdkDir, `server${sdkExt}`);
    const indexPath = join(sdkDir, `index${sdkExt}`);

    if (existsSync(schemaPath)) aliases["andromedus/schema"] = pathToFileURL(schemaPath).href;
    if (existsSync(valuesPath)) aliases["andromedus/values"] = pathToFileURL(valuesPath).href;
    if (existsSync(functionsPath)) aliases["andromedus/functions"] = pathToFileURL(functionsPath).href;
    if (existsSync(indexPath)) aliases["andromedus"] = pathToFileURL(indexPath).href;

    if (existsSync(serverPath)) {
      const serverUrl = pathToFileURL(serverPath).href;
      if (cachedServerExportsFunctions === null) {
        try {
          const mod = (await import(serverUrl)) as Record<string, unknown>;
          cachedServerExportsFunctions = typeof mod.createFunctionBuilders === "function";
        } catch {
          cachedServerExportsFunctions = false;
        }
      }

      if (cachedServerExportsFunctions || !existsSync(functionsPath)) {
        aliases["andromedus/server"] = serverUrl;
      } else {
        // Bridge server.ts + functions.ts cleanly if `server.ts` has not re-exported function builders yet.
        const functionsUrl = pathToFileURL(functionsPath).href;
        const shimPath = join(revDir, "__andromedus_server_shim.mjs");
        const shimCode = [
          `export * from ${JSON.stringify(functionsUrl)};`,
          `export {`,
          `  AndromedusServer,`,
          `  DurangoLiveServer,`,
          `  AndromedusError,`,
          `  DurangoLiveError,`,
          `  createClientToken,`,
          `  createLiveServer,`,
          `  errorCodeToStatus,`,
          `  signWebhookPayload,`,
          `  verifyWebhookSignature,`,
          `} from ${JSON.stringify(serverUrl)};`,
          ``,
        ].join("\n");
        writeFileSync(shimPath, shimCode, "utf8");
        aliases["andromedus/server"] = pathToFileURL(shimPath).href;
      }
    }
  }

  if (explicitAliases) {
    for (const [k, v] of Object.entries(explicitAliases)) {
      aliases[k] = v;
    }
  }

  return aliases;
}

/**
 * Stage, transpile, rewrite imports, and dynamically import all files under `functionsDir`.
 */
export async function stageAndLoadFunctions(options: {
  cwd: string;
  functionsDir: string;
  revision: number;
  moduleAliases?: Record<string, string>;
}): Promise<StageAndLoadResult> {
  const cwd = resolve(options.cwd);
  const functionsDir = resolve(options.functionsDir);
  const buildRoot = join(cwd, ".andromedus", ".build");
  // Startup and hot reload have independent revision counters. ESM caches by
  // URL even after cleanup, so every build needs fresh paths for all imports.
  const revDir = join(buildRoot, `rev-${options.revision}-${randomUUID()}`);

  mkdirSync(revDir, { recursive: true });
  const pkgPath = join(buildRoot, "package.json");
  if (!existsSync(pkgPath)) {
    writeFileSync(pkgPath, '{"type":"module"}\n', "utf8");
  }

  const discovered = discoverFunctionFiles(functionsDir);
  const aliases = await buildDefaultModuleAliases(cwd, revDir, options.moduleAliases);
  const allRelFiles = collectAllStageFiles(functionsDir);

  const errors: Array<{ file: string; message: string }> = [];
  const transpiledEntries: Array<{ relPosix: string; stagedRel: string; code: string }> = [];
  const stagedLookup = new Map<string, string>();

  const sharedFiles = new Set<string>();
  const stage = (relPosix: string, dest: string) => {
    try {
      const raw = readFileSync(resolve(functionsDir, relPosix), "utf8");
      const { code, outExt } = transformCached(raw, relPosix);
      const stagedRel = (dest === relPosix ? stripExt(dest) : dest) + outExt;
      transpiledEntries.push({ relPosix, stagedRel, code });
      stagedLookup.set(relPosix, stagedRel);
      return stagedRel;
    } catch (err) {
      errors.push({
        file: relPosix,
        message: err instanceof Error ? err.message : String(err),
      });
    }
  };
  for (const file of allRelFiles) stage(file, file);

  // Resolve in the source tree. Never append a parent traversal to revDir.
  // Only files in functionsDir participate in endpoint discovery.
  const projectPath = (file: string) => {
    const rel = relative(cwd, file);
    if (isAbsolute(rel) || rel.split(sep).some(part => part.startsWith(".") || part === "node_modules")) return;
    return rel.split(sep).join("/");
  };
  let realRoot: string | undefined;
  const checkedDirs = new Set<string>();
  let wasmCount = 0;
  let wasmSize = 0;
  const resolveModule = (path: string) => {
    if (path === ".." || path.startsWith("../")) {
      // A shared helper can import a module back inside functionsDir.
      path = relative(functionsDir, resolve(functionsDir, path)).split(sep).join("/");
    }
    if (path.endsWith(".wasm")) {
      const prior = stagedLookup.get(path);
      if (prior) return prior;
      const src = resolve(functionsDir, path);
      const rel = projectPath(src);
      try {
        realRoot ??= realpathSync(cwd);
        if (!rel || path.includes("\\") || realpathSync(src) !== join(realRoot, rel)) {
          throw new Error("Use a regular WebAssembly file inside the project.");
        }
        const info = lstatSync(src);
        wasmSize += 4 * Math.ceil(info.size / 3);
        if (!info.isFile() || wasmCount >= 16 || wasmSize > 768 * 1024) {
          throw new Error("Invalid WebAssembly module size or count.");
        }
        const stagedRel = `.wasm/${wasmCount++}.mjs`;
        const encoded = readFileSync(src, "base64");
        const code = `export default new WebAssembly.Module(Uint8Array.from(atob("${encoded}"), c => c.charCodeAt(0)));`;
        // Include the binary in dependency watching and bypass the JS-only startup cache.
        sharedFiles.add(src);
        stagedLookup.set(path, stagedRel);
        transpiledEntries.push({ relPosix: path, stagedRel, code });
        return stagedRel;
      } catch (err) {
        errors.push({ file: path, message: err instanceof Error ? err.message : String(err) });
        return ".wasm/missing.mjs";
      }
    }
    const base = stripExt(path);
    const candidates = [
      ...(base !== path ? [path] : []),
      ...STAGED_SOURCE_EXTS.map(ext => base + ext),
      ...STAGED_SOURCE_EXTS.map(ext => posix.join(path, "index" + ext)),
    ];
    if (path !== ".." && !path.startsWith("../")) {
      for (const file of candidates) {
        const staged = stagedLookup.get(file);
        if (staged) return staged;
      }
      return;
    }

    for (const file of candidates) {
      const staged = stagedLookup.get(file);
      if (staged) return staged;
      const src = resolve(functionsDir, file);
      const rel = projectPath(src);
      if (!rel || file.includes("\\") || /\.d\.ts$/.test(file)) continue;
      realRoot ??= realpathSync(cwd);
      const dir = dirname(src);
      try {
        if (!checkedDirs.has(dir)) {
          if (realpathSync(dir) !== dirname(join(realRoot, rel))) continue;
          checkedDirs.add(dir);
        }
        // Also watch missing candidates so a delete followed by a save recovers.
        sharedFiles.add(src);
        const info = lstatSync(src, { throwIfNoEntry: false });
        if (info?.isSymbolicLink()) break;
        if (!info?.isFile()) continue;
      } catch {
        // A candidate directory can be missing, including during an atomic edit.
        continue;
      }
      return stage(file, ".shared/" + rel);
    }
    // Keep unresolved imports inside this revision even when the original
    // specifier would reach outside the project from the build directory.
    return ".shared/unresolved/" + path.replace(/[^a-z0-9_.-]/gi, "_");
  };

  // Staging a shared dependency appends it to this worklist. Recording it
  // before visiting its imports makes cycles and multiple importers safe.
  for (const entry of transpiledEntries) {
    const rewritten = rewriteImportSpecifiers(entry.code, entry.relPosix, entry.stagedRel, resolveModule, aliases);
    const outPath = join(revDir, ...entry.stagedRel.split("/"));
    mkdirSync(dirname(outPath), { recursive: true });
    writeFileSync(outPath, rewritten, "utf8");
  }

  const importStaged = async (relPosix: string): Promise<Record<string, unknown> | null> => {
    const stagedRel = stagedLookup.get(relPosix);
    if (!stagedRel) return null;
    const absOut = join(revDir, ...stagedRel.split("/"));
    try {
      return (await import(pathToFileURL(absOut).href)) as Record<string, unknown>;
    } catch (err) {
      errors.push({
        file: relPosix,
        message: err instanceof Error ? err.message : String(err),
      });
      return null;
    }
  };

  let schema: SchemaDefinition<any> | null = null;
  if (discovered.schemaFile) {
    const mod = await importStaged(discovered.schemaFile);
    if (mod) {
      if (isSchemaDefinition(mod.default)) {
        schema = mod.default;
      } else {
        errors.push({
          file: discovered.schemaFile,
          message: "schema file default export must be created with defineSchema().",
        });
      }
    }
  }

  let httpRouter: HttpRouter | null = null;
  if (discovered.httpFile) {
    const mod = await importStaged(discovered.httpFile);
    if (mod) {
      if (isHttpRouter(mod.default)) {
        httpRouter = mod.default;
      } else {
        errors.push({
          file: discovered.httpFile,
          message: "http file default export must be created with httpRouter().",
        });
      }
    }
  }

  let cronRegistry: CronRegistry | null = null;
  if (discovered.cronsFile) {
    const mod = await importStaged(discovered.cronsFile);
    if (mod) {
      if (isCronRegistry(mod.default)) {
        cronRegistry = mod.default;
      } else {
        errors.push({
          file: discovered.cronsFile,
          message: "crons file default export must be created with cronJobs().",
        });
      }
    }
  }

  const functions = new Map<string, RegisteredFunction<any, any, any, any>>();
  const queues = new Map<string, { path: string; name: string; def: RegisteredQueue<any> }>();
  const workflows = new Map<string, { path: string; name: string; def: RegisteredWorkflow<any, any> }>();

  const computeTargets = new Map<string, ComputeTarget>();
  let computeRevision: string | undefined;
  for (const modInfo of discovered.modules) {
    const mod = await importStaged(modInfo.relPath);
    if (!mod) continue;
    for (const [exportName, exportedVal] of Object.entries(mod)) {
      const fnPath = `${modInfo.modulePath}:${exportName}`;
      if (isRegisteredFunction(exportedVal)) {
        functions.set(fnPath, exportedVal);
        if (exportedVal.computeCpuMs !== undefined) {
          // Persist a stable code fingerprint, never a staging path or a closure.
          // Restarted jobs must not silently execute a newer ruleset.
          if (!computeRevision) {
            const hash = createHash("sha256");
            for (const file of transpiledEntries) hash.update(file.relPosix).update("\0").update(file.code).update("\0");
            computeRevision = hash.digest("hex");
          }
          computeTargets.set(fnPath, {
            moduleUrl: pathToFileURL(join(revDir, stagedLookup.get(modInfo.relPath)!)).href,
            exportName, cpuMs: exportedVal.computeCpuMs, revision: computeRevision,
          });
        }
      } else if (isRegisteredQueue(exportedVal)) {
        const qName = exportedVal.name ?? fnPath;
        queues.set(qName, { path: fnPath, name: qName, def: exportedVal });
      } else if (isRegisteredWorkflow(exportedVal)) {
        const wfName = exportedVal.name ?? fnPath;
        workflows.set(wfName, { path: fnPath, name: wfName, def: exportedVal });
      }
    }
  }

  return {
    revDir,
    computeTargets,
    sharedFiles,
    discovered,
    schema,
    httpRouter,
    cronRegistry,
    functions,
    queues,
    workflows,
    errors,
  };
}

// ---------------------------------------------------------------------------
// Minimal cron next-run calculator (mirrors dev-server)
// ---------------------------------------------------------------------------

function parseCronField(field: string, min: number, max: number, normalize?: (v: number) => number): Set<number> {
  const values = new Set<number>();
  for (const part of field.split(",")) {
    const [rangePart, stepPart] = part.split("/");
    if (!rangePart) continue;
    const step = stepPart === undefined ? 1 : Math.max(1, Number(stepPart) || 1);
    let start: number;
    let end: number;
    if (rangePart === "*") {
      start = min;
      end = max;
    } else if (rangePart.includes("-")) {
      const [a, b] = rangePart.split("-");
      start = Math.max(min, Number(a));
      end = Math.min(max, Number(b));
    } else {
      start = Number(rangePart);
      end = stepPart === undefined ? start : max;
    }
    for (let v = start; v <= end; v += step) {
      if (v >= min && v <= max) {
        values.add(normalize ? normalize(v) : v);
      }
    }
  }
  return values;
}

function computeNextCronRun(schedule: CronScheduleSpec, nowMs: number): number {
  if (schedule.type === "interval") {
    return nowMs + Math.max(1_000, schedule.intervalMs);
  }
  const fields = schedule.expression.trim().split(/\s+/);
  if (fields.length !== 5) return nowMs + 60_000;
  const [minF, hourF, domF, monF, dowF] = fields as [string, string, string, string, string];
  const minutes = parseCronField(minF, 0, 59);
  const hours = parseCronField(hourF, 0, 23);
  const doms = parseCronField(domF, 1, 31);
  const months = parseCronField(monF, 1, 12);
  const dows = parseCronField(dowF, 0, 7, (v) => (v === 7 ? 0 : v));
  const domWild = domF === "*";
  const dowWild = dowF === "*";

  const start = new Date(Math.floor(nowMs / 60_000) * 60_000 + 60_000);
  const maxYear = start.getUTCFullYear() + 2;
  let year = start.getUTCFullYear();
  let month = start.getUTCMonth() + 1;
  let day = start.getUTCDate();
  let hour = start.getUTCHours();
  let minute = start.getUTCMinutes();

  while (year <= maxYear) {
    if (!months.has(month)) {
      month += 1;
      if (month > 12) {
        month = 1;
        year += 1;
      }
      day = 1;
      hour = 0;
      minute = 0;
      continue;
    }
    const daysInMonth = new Date(Date.UTC(year, month, 0)).getUTCDate();
    if (day > daysInMonth) {
      day = 1;
      month += 1;
      if (month > 12) {
        month = 1;
        year += 1;
      }
      hour = 0;
      minute = 0;
      continue;
    }
    const dow = new Date(Date.UTC(year, month - 1, day)).getUTCDay();
    const dayOk =
      domWild && dowWild
        ? true
        : domWild
          ? dows.has(dow)
          : dowWild
            ? doms.has(day)
            : doms.has(day) || dows.has(dow);
    if (!dayOk) {
      day += 1;
      hour = 0;
      minute = 0;
      continue;
    }
    if (!hours.has(hour)) {
      hour += 1;
      if (hour > 23) {
        hour = 0;
        day += 1;
      }
      minute = 0;
      continue;
    }
    if (!minutes.has(minute)) {
      minute += 1;
      if (minute > 59) {
        minute = 0;
        hour += 1;
        if (hour > 23) {
          hour = 0;
          day += 1;
        }
      }
      continue;
    }
    return Date.UTC(year, month - 1, day, hour, minute, 0, 0);
  }
  return nowMs + 60_000;
}

// ---------------------------------------------------------------------------
// CDC validation & shared ingestion dispatcher (Phase 3)
// ---------------------------------------------------------------------------

const VALID_ROW_CHANGE_OPS = new Set<string>(["insert", "update", "delete"]);
const MAX_CDC_BATCH_SIZE = 1_000;
const MAX_CDC_SOURCE_LENGTH = 128;
const MAX_CDC_CURSOR_LENGTH = 512;
const MAX_CDC_IDEMPOTENCY_KEY_LENGTH = 256;

export function validateRowChanges(changes: unknown, maxCount = MAX_CDC_BATCH_SIZE): RowChange[] {
  if (!Array.isArray(changes)) {
    throw new AndromedusError("invalid", "changes must be an array.");
  }
  if (changes.length > maxCount) {
    throw new AndromedusError("invalid", `changes batch exceeds max limit (${maxCount}).`);
  }
  const now = Date.now();
  const out: RowChange[] = [];
  for (let i = 0; i < changes.length; i += 1) {
    const item = changes[i];
    if (!item || typeof item !== "object" || Array.isArray(item)) {
      throw new AndromedusError("invalid", `Change at index ${i} must be an object.`);
    }
    const obj = item as Record<string, unknown>;
    if (typeof obj.table !== "string" || obj.table.trim().length === 0) {
      throw new AndromedusError("invalid", `Change at index ${i} requires a non-empty string table.`);
    }
    const table = obj.table.trim();
    validateTableName(table);

    if (typeof obj.op !== "string" || !VALID_ROW_CHANGE_OPS.has(obj.op)) {
      throw new AndromedusError(
        "invalid",
        `Change at index ${i} has invalid op ${JSON.stringify(obj.op)}; expected "insert", "update", or "delete".`,
      );
    }
    if (typeof obj.id !== "string" || obj.id.trim().length === 0 || obj.id.length > 256) {
      throw new AndromedusError("invalid", `Change at index ${i} requires a non-empty string id (max 256 chars).`);
    }

    let before: Record<string, unknown> | null = null;
    if (obj.before !== undefined && obj.before !== null) {
      if (typeof obj.before !== "object" || Array.isArray(obj.before)) {
        throw new AndromedusError("invalid", `Change at index ${i} before image must be an object or null.`);
      }
      before = obj.before as Record<string, unknown>;
    }

    let after: Record<string, unknown> | null = null;
    if (obj.after !== undefined && obj.after !== null) {
      if (typeof obj.after !== "object" || Array.isArray(obj.after)) {
        throw new AndromedusError("invalid", `Change at index ${i} after image must be an object or null.`);
      }
      after = obj.after as Record<string, unknown>;
    }

    let ts = now;
    if (obj.ts !== undefined) {
      if (typeof obj.ts !== "number" || !Number.isFinite(obj.ts)) {
        throw new AndromedusError("invalid", `Change at index ${i} ts must be a finite number.`);
      }
      ts = obj.ts;
    }

    const normalized: RowChange = {
      table,
      op: obj.op as RowChange["op"],
      id: obj.id,
      before,
      after,
      ts,
    };
    if (typeof obj.commitSeq === "number" && Number.isFinite(obj.commitSeq)) {
      normalized.commitSeq = obj.commitSeq;
    }
    out.push(normalized);
  }
  return out;
}

export async function ingestCdcChanges(opts: {
  storage: DevStorage;
  reactivity: ReactivityEngine;
  liveBridge: Pick<BackendLiveBridge, "publish" | "invalidate">;
  input: {
    changes: unknown;
    source?: unknown;
    cursor?: unknown;
    idempotencyKey?: unknown;
  };
}): Promise<BackendCdcIngestResult> {
  if (!opts.input || typeof opts.input !== "object" || Array.isArray(opts.input)) {
    throw new AndromedusError("invalid", "CDC ingest requires a JSON object.");
  }

  const validatedChanges = validateRowChanges(opts.input.changes, MAX_CDC_BATCH_SIZE);

  let source = "external";
  if (opts.input.source !== undefined) {
    if (
      typeof opts.input.source !== "string" ||
      opts.input.source.trim().length === 0 ||
      opts.input.source.trim().length > MAX_CDC_SOURCE_LENGTH
    ) {
      throw new AndromedusError(
        "invalid",
        `CDC source must be a non-empty string (max ${MAX_CDC_SOURCE_LENGTH} chars).`,
      );
    }
    source = opts.input.source.trim();
  }

  let cursor: string | null = null;
  if (opts.input.cursor !== undefined && opts.input.cursor !== null) {
    if (typeof opts.input.cursor !== "string" || opts.input.cursor.length > MAX_CDC_CURSOR_LENGTH) {
      throw new AndromedusError("invalid", `CDC cursor must be a string (max ${MAX_CDC_CURSOR_LENGTH} chars).`);
    }
    cursor = opts.input.cursor;
  }

  let idempotencyKey: string | null = null;
  if (
    opts.input.idempotencyKey !== undefined &&
    opts.input.idempotencyKey !== null &&
    opts.input.idempotencyKey !== ""
  ) {
    if (
      typeof opts.input.idempotencyKey !== "string" ||
      opts.input.idempotencyKey.trim().length === 0 ||
      opts.input.idempotencyKey.trim().length > MAX_CDC_IDEMPOTENCY_KEY_LENGTH
    ) {
      throw new AndromedusError(
        "invalid",
        `CDC idempotencyKey must be a non-empty string (max ${MAX_CDC_IDEMPOTENCY_KEY_LENGTH} chars).`,
      );
    }
    idempotencyKey = opts.input.idempotencyKey.trim();
  }

  const recorded = opts.storage.appRecordChanges(validatedChanges, {
    source,
    cursor,
    idempotencyKey,
  });

  if (recorded.deduplicated) {
    return {
      accepted: 0,
      deduplicated: true,
      commitSeq: recorded.commitSeq,
      matchedSubscriptions: 0,
      deltaCount: 0,
      invalidationCount: 0,
    };
  }

  opts.reactivity.pruneExpired();
  const plan = opts.reactivity.matchChanges(validatedChanges, recorded.commitSeq);

  for (const delta of plan.deltas) {
    await opts.liveBridge.publish(delta.topic, {
      event: ROW_DIFF_EVENT,
      payload: delta.payload,
    });
  }
  for (const topic of plan.invalidations) {
    await opts.liveBridge.invalidate([topic]);
  }
  if (plan.legacyTableTopics.length > 0) {
    await opts.liveBridge.invalidate(plan.legacyTableTopics);
  }

  return {
    accepted: recorded.accepted,
    deduplicated: false,
    commitSeq: recorded.commitSeq,
    matchedSubscriptions: plan.matchedSubscriptionIds.length,
    deltaCount: plan.deltas.length,
    invalidationCount: plan.invalidations.length,
  };
}

// ---------------------------------------------------------------------------
// DatabaseReader & DatabaseWriter factories (with Phase 3 read/write tracking)
// ---------------------------------------------------------------------------

interface RecordedReadOp {
  dependency: ReadDependency;
  resultRef: unknown;
  order?: QueryOrder;
  limit?: number;
  resultCount?: number;
  isDone?: boolean;
  firstRowId?: string | null;
}

function inferReactivityRegistration(
  fnPath: string,
  argsKey: string,
  recordedReads: readonly RecordedReadOp[],
  value: unknown,
): RegisterSubscriptionInput {
  const readSet = recordedReads.map((r) => r.dependency);
  let mode: ReactivityMode = "invalidate";
  let table: string | undefined;
  let order: QueryOrder | undefined;
  let limit: number | undefined;
  let resultCount: number | undefined;
  let isDone: boolean | undefined;
  let firstRowId: string | null | undefined;

  if (recordedReads.length === 1) {
    const only = recordedReads[0]!;
    const dep = only.dependency;

    if (dep.kind === "point") {
      table = dep.table;
      if (value === only.resultRef || (value === null && only.resultRef === null)) {
        mode = "row_single";
        resultCount = value !== null ? 1 : 0;
      }
    } else if (dep.kind === "scan") {
      table = dep.table;
      if (dep.resultShape === "list" && value === only.resultRef && Array.isArray(value)) {
        mode = "row_list";
        order = only.order;
        limit = only.limit;
        resultCount = value.length;
        isDone = only.isDone;
      } else if (
        dep.resultShape === "single" &&
        (value === only.resultRef || (value === null && only.resultRef === null))
      ) {
        mode = "row_first";
        order = only.order;
        limit = only.limit;
        resultCount = value !== null ? 1 : 0;
        isDone = only.isDone;
        firstRowId = only.firstRowId;
      } else if (
        dep.resultShape === "paginated" &&
        value === only.resultRef &&
        typeof value === "object" &&
        value !== null &&
        Array.isArray((value as { items?: unknown }).items)
      ) {
        mode = "row_paginated";
        order = only.order;
        limit = only.limit;
        resultCount = (value as { items: unknown[] }).items.length;
        isDone = only.isDone;
      }
    }
  }

  return {
    fnPath,
    argsKey,
    readSet,
    mode,
    ...(table !== undefined ? { table } : {}),
    ...(order !== undefined ? { order } : {}),
    ...(limit !== undefined ? { limit } : {}),
    ...(resultCount !== undefined ? { resultCount } : {}),
    ...(isDone !== undefined ? { isDone } : {}),
    ...(firstRowId !== undefined ? { firstRowId } : {}),
  };
}

interface TableQueryPlan extends AppQueryPlan {
  search?: {
    indexName: string;
    searchField?: string;
    query: string;
    filters: Record<string, unknown>;
  };
}

function encodeSearchCursor(offset: number): string {
  return Buffer.from(JSON.stringify({ offset }), "utf8").toString("base64url");
}

function decodeSearchCursor(cursor: string | null | undefined): number {
  if (!cursor) return 0;
  try {
    const parsed = JSON.parse(Buffer.from(cursor, "base64url").toString("utf8")) as {
      offset?: unknown;
    };
    if (typeof parsed?.offset === "number" && Number.isInteger(parsed.offset) && parsed.offset >= 0) {
      return parsed.offset;
    }
  } catch {
    // Fall through
  }
  throw new AndromedusError("invalid", `Invalid pagination cursor: ${JSON.stringify(cursor)}.`);
}

function createTableQueryBuilder<TDoc extends Record<string, unknown>>(
  storage: DevStorage,
  table: string,
  readTables: Set<string>,
  initialPlan: TableQueryPlan = {},
  recordedReads?: RecordedReadOp[],
): TableQueryBuilder<TDoc> {
  const clone = (nextPlan: TableQueryPlan): TableQueryBuilder<TDoc> =>
    createTableQueryBuilder<TDoc>(storage, table, readTables, nextPlan, recordedReads);

  const executeSearchPlan = (
    limitOverride?: number,
    cursorOverride?: string | null,
  ): { items: Record<string, unknown>[]; nextCursor: string | null; isDone: boolean; totalCount: number } => {
    const searchSpec = initialPlan.search!;
    const hasPostFilter = Boolean(initialPlan.where || initialPlan.filter || initialPlan.order || cursorOverride);
    const fetchLimit =
      hasPostFilter || limitOverride === undefined || limitOverride === 0
        ? 200
        : Math.max(1, Math.min(200, Math.floor(limitOverride)));

    const res = storage.appSearch(table, {
      indexName: searchSpec.indexName,
      ...(searchSpec.searchField !== undefined ? { searchField: searchSpec.searchField } : {}),
      query: searchSpec.query,
      ...(Object.keys(searchSpec.filters).length > 0 ? { filter: searchSpec.filters } : {}),
      limit: fetchLimit,
    });

    let docs = res.items;
    if (initialPlan.where) {
      const w = initialPlan.where;
      docs = docs.filter((d) => matchesWhere(d, w));
    }
    if (initialPlan.filter) {
      const expr = initialPlan.filter;
      docs = docs.filter((d) => matchesFilterExpr(d, expr));
    }
    if (initialPlan.order) {
      const mult = initialPlan.order.direction === "desc" ? -1 : 1;
      const primaryField = initialPlan.order.field ?? "_creationTime";
      docs = [...docs].sort((a, b) => {
        const primary = compareSortValues(
          getFieldPath(a, primaryField),
          getFieldPath(b, primaryField),
        );
        if (primary !== 0) return primary * mult;
        if (primaryField !== "_id") {
          const tie = compareSortValues(a._id, b._id);
          if (tie !== 0) return tie;
        }
        return 0;
      });
    }

    const totalCount = docs.length;
    const offset = decodeSearchCursor(cursorOverride ?? initialPlan.cursor);
    const effectiveLimit = limitOverride ?? initialPlan.limit;

    if (effectiveLimit !== undefined) {
      const lim = Math.floor(effectiveLimit);
      if (!Number.isFinite(lim) || lim < 0) {
        throw new AndromedusError("invalid", "Query limit must be a non-negative integer.");
      }
      const items = docs.slice(offset, offset + lim);
      const nextOffset = offset + items.length;
      const isDone = nextOffset >= totalCount || lim === 0;
      return {
        items,
        nextCursor: isDone ? null : encodeSearchCursor(nextOffset),
        isDone,
        totalCount,
      };
    }

    return {
      items: docs.slice(offset),
      nextCursor: null,
      isDone: true,
      totalCount,
    };
  };

  const resolveOrder = (): QueryOrder => ({
    field: initialPlan.order?.field ?? "_creationTime",
    direction: initialPlan.order?.direction ?? "asc",
  });

  const buildScanDependency = (
    resultShape: "single" | "list" | "paginated" | "count",
    extra?: { limit?: number; cursor?: string | null; order?: QueryOrder },
  ): ReadDependency => {
    const dep: Extract<ReadDependency, { kind: "scan" }> = {
      kind: "scan",
      table,
      resultShape,
    };
    if (initialPlan.index) {
      dep.indexName = initialPlan.index.name;
      dep.clauses = [...initialPlan.index.clauses];
    }
    if (initialPlan.where) {
      dep.where = { ...initialPlan.where };
    }
    if (initialPlan.filter) {
      dep.filter = initialPlan.filter;
    }
    if (extra?.order) {
      dep.order = extra.order;
    }
    if (extra?.limit !== undefined) {
      dep.limit = extra.limit;
    }
    if (extra?.cursor !== undefined) {
      dep.cursor = extra.cursor;
    }
    return dep;
  };

  const builder: TableQueryBuilder<TDoc> = {
    withIndex(indexName: string, range?: (q: IndexRangeBuilder) => IndexRangeBuilder) {
      const idxBuilder = range ? range(createIndexRangeBuilder()) : createIndexRangeBuilder();
      return clone({
        ...initialPlan,
        index: { name: indexName, clauses: idxBuilder.clauses },
      });
    },

    withSearchIndex(indexName: string, queryFn: (q: SearchQueryBuilder) => SearchQueryBuilder) {
      const built = queryFn(createSearchQueryBuilder());
      if (typeof built.searchQuery !== "string") {
        throw new AndromedusError(
          "invalid",
          `withSearchIndex("${indexName}") requires calling q.search(field, query).`,
        );
      }
      return clone({
        ...initialPlan,
        search: {
          indexName,
          ...(built.searchField !== undefined ? { searchField: built.searchField } : {}),
          query: built.searchQuery,
          filters: { ...built.filters },
        },
      });
    },

    filter(predicate: (q: FilterBuilder) => FilterExpression) {
      const nextExpr = predicate(createFilterBuilder());
      const combined: FilterExpression = initialPlan.filter
        ? { type: "and", clauses: [initialPlan.filter, nextExpr] }
        : nextExpr;
      return clone({
        ...initialPlan,
        filter: combined,
      });
    },

    where(match: Partial<TDoc>) {
      return clone({
        ...initialPlan,
        where: { ...(initialPlan.where ?? {}), ...(match as Record<string, unknown>) },
      });
    },

    order(direction: "asc" | "desc", field?: keyof TDoc & string) {
      return clone({
        ...initialPlan,
        order: { direction, ...(field !== undefined ? { field } : {}) },
      });
    },

    async take(n: number): Promise<TDoc[]> {
      readTables.add(table);
      if (initialPlan.search) {
        const res = executeSearchPlan(n);
        const items = res.items as TDoc[];
        if (recordedReads) {
          recordedReads.push({
            dependency: { kind: "raw", tables: [table] },
            resultRef: items,
          });
        }
        return items;
      }
      const res = storage.appQuery(table, { ...initialPlan, limit: n, omitTotalCount: true });
      const items = res.items as TDoc[];
      if (recordedReads) {
        const order = resolveOrder();
        recordedReads.push({
          dependency: buildScanDependency("list", { limit: n, order }),
          resultRef: items,
          order,
          limit: n,
          resultCount: items.length,
          isDone: res.isDone,
        });
      }
      return items;
    },

    async first(): Promise<TDoc | null> {
      readTables.add(table);
      if (initialPlan.search) {
        const res = executeSearchPlan(1);
        const row = (res.items[0] as TDoc | undefined) ?? null;
        if (recordedReads) {
          recordedReads.push({
            dependency: { kind: "raw", tables: [table] },
            resultRef: row,
          });
        }
        return row;
      }
      const res = storage.appQuery(table, { ...initialPlan, limit: 1, omitTotalCount: true });
      const row = (res.items[0] as TDoc | undefined) ?? null;
      if (recordedReads) {
        const order = resolveOrder();
        const firstRowId =
          row !== null && typeof row._id === "string" ? row._id : null;
        recordedReads.push({
          dependency: buildScanDependency("single", { limit: 1, order }),
          resultRef: row,
          order,
          limit: 1,
          resultCount: row !== null ? 1 : 0,
          isDone: res.isDone,
          firstRowId,
        });
      }
      return row;
    },

    async unique(): Promise<TDoc | null> {
      readTables.add(table);
      if (initialPlan.search) {
        const res = executeSearchPlan(2);
        if (res.items.length > 1) {
          throw new AndromedusError(
            "conflict",
            `unique() expected at most 1 document in table "${table}", found ${res.totalCount}.`,
            { status: 409 },
          );
        }
        const row = (res.items[0] as TDoc | undefined) ?? null;
        if (recordedReads) {
          recordedReads.push({
            dependency: { kind: "raw", tables: [table] },
            resultRef: row,
          });
        }
        return row;
      }
      const res = storage.appQuery(table, { ...initialPlan, limit: 2 });
      if (res.items.length > 1) {
        throw new AndromedusError(
          "conflict",
          `unique() expected at most 1 document in table "${table}", found ${res.totalCount ?? res.items.length}.`,
          { status: 409 },
        );
      }
      const row = (res.items[0] as TDoc | undefined) ?? null;
      if (recordedReads) {
        const order = resolveOrder();
        const firstRowId =
          row !== null && typeof row._id === "string" ? row._id : null;
        recordedReads.push({
          dependency: buildScanDependency("single", { limit: 1, order }),
          resultRef: row,
          order,
          limit: 1,
          resultCount: row !== null ? 1 : 0,
          isDone: true,
          firstRowId,
        });
      }
      return row;
    },

    async collect(): Promise<TDoc[]> {
      readTables.add(table);
      if (initialPlan.search) {
        const res = executeSearchPlan();
        const items = res.items as TDoc[];
        if (recordedReads) {
          recordedReads.push({
            dependency: { kind: "raw", tables: [table] },
            resultRef: items,
          });
        }
        return items;
      }
      const res = storage.appQuery(table, initialPlan);
      const items = res.items as TDoc[];
      if (recordedReads) {
        const order = resolveOrder();
        recordedReads.push({
          dependency: buildScanDependency("list", {
            order,
            ...(initialPlan.limit !== undefined ? { limit: initialPlan.limit } : {}),
          }),
          resultRef: items,
          order,
          ...(initialPlan.limit !== undefined ? { limit: initialPlan.limit } : {}),
          resultCount: items.length,
          isDone: res.isDone,
        });
      }
      return items;
    },

    async count(): Promise<number> {
      readTables.add(table);
      if (initialPlan.search) {
        const res = executeSearchPlan(0);
        const total = res.totalCount;
        if (recordedReads) {
          recordedReads.push({
            dependency: { kind: "raw", tables: [table] },
            resultRef: total,
          });
        }
        return total;
      }
      const res = storage.appQuery(table, { ...initialPlan, limit: 0 });
      const total = res.totalCount ?? 0;
      if (recordedReads) {
        recordedReads.push({
          dependency: buildScanDependency("count"),
          resultRef: total,
        });
      }
      return total;
    },

    async aggregate(spec: AggregateSpec<TDoc>): Promise<AggregateResult> {
      readTables.add(table);
      const out = initialPlan.search
        ? computeJsAggregate(
            executeSearchPlan().items as Record<string, unknown>[],
            spec as AggregateSpec<Record<string, unknown>>,
            table,
          )
        : storage.appAggregate(
            table,
            spec as AggregateSpec<Record<string, unknown>>,
            initialPlan,
          );
      if (recordedReads) {
        recordedReads.push({
          dependency: initialPlan.search ? { kind: "raw", tables: [table] } : buildScanDependency("count"),
          resultRef: out,
        });
      }
      return out;
    },

    async paginate(opts: PaginateOptions): Promise<PaginateResult<TDoc>> {
      readTables.add(table);
      const cursor = opts.cursor ?? null;
      if (initialPlan.search) {
        const res = executeSearchPlan(opts.limit, cursor);
        const page: PaginateResult<TDoc> = {
          items: res.items as TDoc[],
          nextCursor: res.nextCursor,
          isDone: res.isDone,
        };
        if (recordedReads) {
          recordedReads.push({
            dependency: { kind: "raw", tables: [table] },
            resultRef: page,
          });
        }
        return page;
      }
      const res = storage.appQuery(table, {
        ...initialPlan,
        limit: opts.limit,
        omitTotalCount: true,
        cursor,
      });
      const page: PaginateResult<TDoc> = {
        items: res.items as TDoc[],
        nextCursor: res.nextCursor,
        isDone: res.isDone,
      };
      if (recordedReads) {
        const order = resolveOrder();
        recordedReads.push({
          dependency: buildScanDependency("paginated", {
            order,
            limit: opts.limit,
            cursor,
          }),
          resultRef: page,
          order,
          limit: opts.limit,
          resultCount: page.items.length,
          isDone: page.isDone,
        });
      }
      return page;
    },
  };

  return builder;
}

function createDatabaseReader(
  storage: DevStorage,
  readTables: Set<string>,
  recordedReads?: RecordedReadOp[],
): DatabaseReader<any> {
  return {
    async get(table: string, id: string) {
      readTables.add(table);
      const row = storage.appGet(table, id);
      if (recordedReads) {
        recordedReads.push({
          dependency: { kind: "point", table, id },
          resultRef: row,
          resultCount: row !== null ? 1 : 0,
        });
      }
      return row;
    },
    query(table: string) {
      return createTableQueryBuilder(storage, table, readTables, {}, recordedReads);
    },
    async vectorSearch<T extends string>(
      table: T,
      indexName: string,
      opts: VectorSearchOptions,
    ): Promise<Array<VectorSearchHit<any>>> {
      readTables.add(table);
      const hits = storage.appVectorSearch(table, {
        indexName,
        vector: opts.vector,
        ...(opts.limit !== undefined ? { limit: opts.limit } : {}),
        ...(opts.filter !== undefined ? { filter: opts.filter } : {}),
        ...(opts.metric !== undefined ? { metric: opts.metric } : {}),
        ...(opts.minScore !== undefined ? { minScore: opts.minScore } : {}),
      });
      if (recordedReads) {
        recordedReads.push({
          dependency: { kind: "raw", tables: [table] },
          resultRef: hits,
        });
      }
      return hits;
    },
    async sql<Row extends Record<string, unknown> = Record<string, unknown>>(
      statement: string,
      params?: readonly unknown[],
    ): Promise<Row[]> {
      const res = storage.appSqlQuery(statement, params);
      for (const t of res.tables) readTables.add(t);
      if (recordedReads) {
        recordedReads.push({
          dependency: { kind: "raw", tables: [...res.tables] },
          resultRef: res.rows,
        });
      }
      return res.rows as Row[];
    },
  };
}

function isReadSqlStatement(sql: string): boolean {
  return isReadOnlyAppSql(sql);
}

function createDatabaseWriter(
  storage: DevStorage,
  schema: SchemaDefinition<any> | null,
  readTables: Set<string>,
  writtenTables: Set<string>,
  rowChanges: RowChange[],
  rawSqlMutatedTables: Set<string>,
): DatabaseWriter<any> {
  const reader = createDatabaseReader(storage, readTables);

  return {
    ...reader,

    async sql<Row extends Record<string, unknown> = Record<string, unknown>>(
      statement: string,
      params?: readonly unknown[],
    ): Promise<Row[]> {
      if (isReadSqlStatement(statement)) {
        return reader.sql<Row>(statement, params);
      }
      const res = storage.appSqlMutate(statement, params);
      for (const t of res.mutatedTables) {
        writtenTables.add(t);
        rawSqlMutatedTables.add(t);
      }
      return res.rows as Row[];
    },

    async insert(table: string, value: Record<string, unknown>) {
      const tableDef = schema?.tables[table];
      let payload = value;
      if (tableDef) {
        const parsed = tableDef.validator.parse(value) as Record<string, unknown>;
        payload = value._id !== undefined ? { ...parsed, _id: value._id } : parsed;
      }
      const inserted = storage.appInsert(table, payload);
      writtenTables.add(table);
      rowChanges.push({
        table,
        op: "insert",
        id: String(inserted._id),
        before: null,
        after: inserted,
        ts: Date.now(),
      });
      return inserted._id as any;
    },

    async patch(table: string, id: string, value: Record<string, unknown>) {
      const { before, after } = storage.appPatchWithBefore(table, id, value);
      const tableDef = schema?.tables[table];
      if (tableDef) {
        // Validate merged document inside the active transaction so invalid patches roll back cleanly.
        const { _id: _omitId, _creationTime: _omitTime, ...rest } = after;
        tableDef.validator.parse(rest);
      }
      writtenTables.add(table);
      rowChanges.push({
        table,
        op: "update",
        id: String(after._id ?? id),
        before,
        after,
        ts: Date.now(),
      });
    },

    async replace(table: string, id: string, value: Record<string, unknown>) {
      const tableDef = schema?.tables[table];
      const payload = tableDef ? (tableDef.validator.parse(value) as Record<string, unknown>) : value;
      const { before, after } = storage.appReplaceWithBefore(table, id, payload);
      writtenTables.add(table);
      rowChanges.push({
        table,
        op: "update",
        id: String(after._id ?? id),
        before,
        after,
        ts: Date.now(),
      });
    },

    async delete(table: string, id: string) {
      const before = storage.appDeleteWithBefore(table, id);
      if (before !== null) {
        writtenTables.add(table);
        rowChanges.push({
          table,
          op: "delete",
          id: String(before._id ?? id),
          before,
          after: null,
          ts: Date.now(),
        });
        return true;
      }
      return false;
    },
  };
}

// ---------------------------------------------------------------------------
// BackendRuntime
// ---------------------------------------------------------------------------

export class BackendRuntime {
  readonly cwd: string;
  readonly functionsDir: string;
  readonly reactivity: ReactivityEngine;
  private readonly storage: DevStorage;
  private readonly env: Record<string, string | undefined>;
  private readonly liveBridge: BackendLiveBridge;
  private readonly onReload?: (info: BackendReloadInfo) => void;
  private readonly fetchImpl: FetchLike;
  private readonly moduleAliases?: Record<string, string>;
  private readonly debounceMs: number;
  private readonly watchEnabled: boolean;

  private revision = 0;
  private rooms = new Map<string, { data: string; until: number }>();
  private votes = new Map<string, { data: string; until: number }>();
  private readonly sessionIdentity: { projectId: string; signingSecret: string };
  private activeRevDir: string | null = null;
  private computeTargets = new Map<string, ComputeTarget>();

  private currentSchema: SchemaDefinition<any> | null = null;
  private currentHttpRouter: HttpRouter | null = null;
  private currentCrons: CronJobSpec[] = [];
  private cronNextRunAt = new Map<string, number>();
  private functions = new Map<string, RegisteredFunction<any, any, any, any>>();
  private queues = new Map<string, { path: string; name: string; def: RegisteredQueue<any> }>();
  private workflows = new Map<string, { path: string; name: string; def: RegisteredWorkflow<any, any> }>();
  private manifest: BackendManifest;
  private logs: BackendExecutionLogEntry[] = [];

  private watcher: FSWatcher | null = null;
  private sharedFiles = new Set<string>();
  private sharedWatchers = new Map<string, FSWatcher>();
  private watchTimer: ReturnType<typeof setTimeout> | null = null;
  private pendingWatchFiles = new Set<string>();
  private reloadChain: Promise<void> = Promise.resolve();
  private closed = false;

  constructor(options: BackendRuntimeOptions) {
    this.cwd = resolve(options.cwd);
    this.functionsDir = resolve(options.functionsDir);
    this.reactivity = new ReactivityEngine();
    this.storage = options.storage;
    this.env = options.env ?? process.env;
    this.liveBridge = options.liveBridge;
    this.sessionIdentity = options.sessionIdentity ?? { projectId: "local", signingSecret: randomUUID() };
    this.onReload = options.onReload;
    this.fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.moduleAliases = options.moduleAliases;
    this.debounceMs = options.debounceMs ?? DEFAULT_WATCH_DEBOUNCE_MS;
    this.watchEnabled = options.watch ?? false;

    this.manifest = {
      version: "0",
      reloadedAt: 0,
      functionsDir: this.functionsDir,
      hasSchema: false,
      tables: [],
      queries: [],
      mutations: [],
      actions: [],
      httpRoutes: [],
      crons: [],
      queues: [],
      workflows: [],
      errors: [],
    };
  }

  /**
   * Load (or reload) functions, schema, HTTP router, and crons from disk.
   */
  async load(): Promise<BackendManifest> {
    const nextRev = ++this.revision;

    const loaded = await stageAndLoadFunctions({
      cwd: this.cwd,
      functionsDir: this.functionsDir,
      revision: nextRev,
      moduleAliases: this.moduleAliases,
    });

    return this.applyLoaded(loaded, nextRev);
  }

  /**
   * Apply an already-staged function load result without re-transpiling on disk.
   */
  applyLoaded(
    loaded: Awaited<ReturnType<typeof stageAndLoadFunctions>>,
    rev?: number,
  ): BackendManifest {
    const prevRevDir = this.activeRevDir;
    const nextRev = rev ?? ++this.revision;
    this.activeRevDir = loaded.revDir;
    this.computeTargets = loaded.computeTargets;
    this.sharedFiles = loaded.sharedFiles;

    let tables: string[] = [];
    if (loaded.schema) {
      const snap: SchemaSnapshot = loaded.schema.toSnapshot();
      const applied = this.storage.appApplySchema(snap);
      tables = applied.tables;
    } else {
      tables = this.storage.appGetSchema().tables.map((t) => t.name);
    }

    this.rooms = new Map();
    this.votes = new Map();
    this.currentSchema = loaded.schema;
    this.currentHttpRouter = loaded.httpRouter;
    this.functions = loaded.functions;
    this.queues = loaded.queues;
    this.workflows = loaded.workflows;
    this.syncCrons(loaded.cronRegistry ? loaded.cronRegistry.list() : []);

    this.manifest = this.buildManifest({
      version: String(nextRev),
      tables,
      hasSchema: loaded.schema !== null,
      errors: loaded.errors,
    });

    this.storage.appSetManifest(
      this.manifest as unknown as Record<string, unknown>,
      this.manifest.version,
    );

    // Clean up previous staged build directory
    if (prevRevDir && prevRevDir !== loaded.revDir) {
      try {
        rmSync(prevRevDir, { recursive: true, force: true });
      } catch {
        // Ignore cleanup errors
      }
    }

    if ((this.watchEnabled || this.watcher) && !this.closed) {
      this.startWatching();
    }

    return this.manifest;
  }

  /**
   * Alias for `load()`, serialized through `reloadChain`.
   */
  async reload(): Promise<BackendManifest> {
    let result: BackendManifest = this.manifest;
    const run = async () => {
      result = await this.load();
    };
    this.reloadChain = this.reloadChain.then(run, run);
    await this.reloadChain;
    return result;
  }

  /**
   * Register schema, HTTP router, crons, and function modules directly in memory (great for unit tests).
   */
  registerModulesInMemory(reg: InMemoryBackendRegistration): BackendManifest {
    const nextRev = ++this.revision;
    let tables: string[] = [];
    if (reg.schema) {
      const applied = this.storage.appApplySchema(reg.schema.toSnapshot());
      tables = applied.tables;
      this.currentSchema = reg.schema;
    } else {
      tables = this.storage.appGetSchema().tables.map((t) => t.name);
    }

    this.rooms = new Map();
    this.votes = new Map();
    this.currentHttpRouter = reg.http ?? null;
    this.functions = new Map();
    this.computeTargets.clear();
    this.queues = new Map();
    this.workflows = new Map();

    if (reg.modules) {
      for (const [modulePath, mod] of Object.entries(reg.modules)) {
        for (const [exportName, val] of Object.entries(mod)) {
          const fnPath = `${modulePath}:${exportName}`;
          if (isRegisteredFunction(val)) {
            this.functions.set(fnPath, val);
          } else if (isRegisteredQueue(val)) {
            const qName = val.name ?? fnPath;
            this.queues.set(qName, { path: fnPath, name: qName, def: val });
          } else if (isRegisteredWorkflow(val)) {
            const wfName = val.name ?? fnPath;
            this.workflows.set(wfName, { path: fnPath, name: wfName, def: val });
          }
        }
      }
    }

    this.syncCrons(reg.crons ? reg.crons.list() : []);

    this.manifest = this.buildManifest({
      version: String(nextRev),
      tables,
      hasSchema: this.currentSchema !== null,
      errors: [],
    });

    this.storage.appSetManifest(
      this.manifest as unknown as Record<string, unknown>,
      this.manifest.version,
    );

    return this.manifest;
  }

  private syncCrons(crons: CronJobSpec[]): void {
    this.currentCrons = crons;
    const now = Date.now();
    const nextMap = new Map<string, number>();
    for (const cron of crons) {
      const existing = this.cronNextRunAt.get(cron.name);
      nextMap.set(cron.name, existing ?? computeNextCronRun(cron.schedule, now));
    }
    this.cronNextRunAt = nextMap;
  }

  private buildManifest(info: {
    version: string;
    tables: string[];
    hasSchema: boolean;
    errors: Array<{ file: string; message: string }>;
  }): BackendManifest {
    const queries: BackendFunctionManifestEntry[] = [];
    const mutations: BackendFunctionManifestEntry[] = [];
    const actions: BackendFunctionManifestEntry[] = [];

    const sortedPaths = [...this.functions.keys()].sort();
    for (const path of sortedPaths) {
      const fn = this.functions.get(path)!;
      const colonIdx = path.lastIndexOf(":");
      const module = colonIdx >= 0 ? path.slice(0, colonIdx) : path;
      const name = colonIdx >= 0 ? path.slice(colonIdx + 1) : path;
      const entry: BackendFunctionManifestEntry = {
        path,
        module,
        name,
        kind: fn.kind,
        visibility: fn.visibility,
        argsSchema: fn.argsSchemaJson,
        ...(fn.computeCpuMs !== undefined ? { computeCpuMs: fn.computeCpuMs } : {}),
        ...(fn.edgeCache !== undefined ? { edgeCache: fn.edgeCache } : {}),
        ...(fn.returnsSchemaJson !== undefined ? { returnsSchema: fn.returnsSchemaJson } : {}),
      };
      if (fn.kind === "query") queries.push(entry);
      else if (fn.kind === "mutation") mutations.push(entry);
      else actions.push(entry);
    }

    const httpRoutes: BackendHttpRouteManifestEntry[] = (this.currentHttpRouter?.routes ?? []).map((r) => ({
      method: r.method,
      ...(r.path !== undefined ? { path: r.path } : {}),
      ...(r.pathPrefix !== undefined ? { pathPrefix: r.pathPrefix } : {}),
    }));

    const crons: BackendCronManifestEntry[] = this.currentCrons.map((c) => ({
      name: c.name,
      schedule: c.schedule,
      functionPath: c.functionPath,
      args: c.args,
    }));

    const queues: BackendQueueManifestEntry[] = [...this.queues.values()]
      .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
      .map((q) => ({
        name: q.name,
        path: q.path,
        ...(q.def.maxRetries !== undefined ? { maxRetries: q.def.maxRetries } : {}),
        ...(q.def.maxBatchSize !== undefined ? { maxBatchSize: q.def.maxBatchSize } : {}),
        ...(q.def.backoff !== undefined ? { backoff: q.def.backoff } : {}),
        ...(q.def.deadLetterQueue !== undefined ? { deadLetterQueue: q.def.deadLetterQueue } : {}),
      }));

    const workflows: BackendWorkflowManifestEntry[] = [...this.workflows.values()]
      .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
      .map((w) => ({
        name: w.name,
        path: w.path,
        argsSchema: w.def.argsSchemaJson,
        ...(w.def.returnsSchemaJson !== undefined ? { returnsSchema: w.def.returnsSchemaJson } : {}),
      }));

    return {
      version: info.version,
      reloadedAt: Date.now(),
      functionsDir: this.functionsDir,
      hasSchema: info.hasSchema,
      tables: info.tables,
      queries,
      mutations,
      actions,
      httpRoutes,
      crons,
      queues,
      workflows,
      errors: info.errors,
    };
  }

  getManifest(): BackendManifest {
    return this.manifest;
  }

  getReactivityStats(): ReactivityEngineStats {
    this.reactivity.pruneExpired();
    return this.reactivity.getStats();
  }

  async ingestCdc(input: BackendCdcIngestInput): Promise<BackendCdcIngestResult> {
    return ingestCdcChanges({
      storage: this.storage,
      reactivity: this.reactivity,
      liveBridge: this.liveBridge,
      input,
    });
  }

  getLogs(filter?: BackendLogsFilter): BackendExecutionLogEntry[] {
    let entries = this.logs;
    if (filter?.kind) {
      entries = entries.filter((e) => e.kind === filter.kind);
    }
    if (filter?.path) {
      entries = entries.filter((e) => e.path === filter.path);
    }
    if (filter?.onlyErrors) {
      entries = entries.filter((e) => !e.ok);
    }
    const limit =
      typeof filter?.limit === "number" && Number.isFinite(filter.limit) && filter.limit > 0
        ? Math.min(MAX_EXECUTION_LOGS, Math.floor(filter.limit))
        : 100;
    return entries.slice(-limit).reverse();
  }

  private recordLog(entry: Omit<BackendExecutionLogEntry, "id" | "ts">): void {
    this.logs.push({
      id: randomUUID(),
      ts: Date.now(),
      ...entry,
    });
    if (this.logs.length > MAX_EXECUTION_LOGS) {
      this.logs.splice(0, this.logs.length - MAX_EXECUTION_LOGS);
    }
  }

  // -------------------------------------------------------------------------
  // Context builders
  // -------------------------------------------------------------------------

  private buildSchedulerCtx(
    buffer?: Array<() => Promise<void>>,
  ): FunctionSchedulerCtx {
    const scheduleFn = async (
      timing: { delayMs?: number; runAt?: number },
      fnRefOrPath: FunctionReference<any, any, any, any> | string,
      args?: Record<string, unknown>,
      opts?: ScheduleOptions,
    ): Promise<ScheduledJob> => {
      const fnPath = getFunctionPath(fnRefOrPath);
      const jobId = opts?.id ?? randomUUID();
      const now = Date.now();
      const runAt =
        timing.runAt !== undefined
          ? timing.runAt
          : now + Math.max(0, Math.floor(timing.delayMs ?? 0));
      const payload = {
        __andromedusFn: true,
        path: fnPath,
        args: args ?? {},
      };

      const doSchedule = async () => {
        await this.liveBridge.scheduleJob({
          id: jobId,
          name: `__fn:${fnPath}`,
          payload,
          runAt,
          opts,
        });
      };

      if (buffer) {
        buffer.push(doSchedule);
        return {
          id: jobId,
          name: `__fn:${fnPath}`,
          payload,
          runAt,
          status: "scheduled",
          attempts: 0,
          maxAttempts: opts?.maxAttempts ?? 3,
          backoffMs: opts?.backoffMs ?? 1000,
          intervalMs: null,
          cron: null,
          webhookUrl: null,
          lastError: null,
          createdAt: now,
          updatedAt: now,
        };
      }

      return this.liveBridge.scheduleJob({
        id: jobId,
        name: `__fn:${fnPath}`,
        payload,
        runAt,
        opts,
      });
    };

    const bridge = this.liveBridge;
    return {
      runAfter(delayMs: number, fnRefOrPath: any, args?: any, opts?: ScheduleOptions) {
        return scheduleFn({ delayMs }, fnRefOrPath, args, opts);
      },
      runAt(when: Date | number, fnRefOrPath: any, args?: any, opts?: ScheduleOptions) {
        const ts = when instanceof Date ? when.getTime() : when;
        return scheduleFn({ runAt: ts }, fnRefOrPath, args, opts);
      },
      async cancel(id: string, opts?: LiveRoutingOptions) {
        if (buffer) {
          buffer.push(async () => {
            await bridge.cancelJob(id, opts);
          });
          return { canceled: true };
        }
        return bridge.cancelJob(id, opts);
      },
    };
  }

  private buildLiveCtx(buffer?: Array<() => Promise<void>>): FunctionLiveCtx {
    if (!buffer) {
      return {
        publish: (topic, input, opts) => this.liveBridge.publish(topic, input, opts),
        invalidate: (topics, opts) => this.liveBridge.invalidate(topics, opts),
        presence: (topic, opts) => this.liveBridge.presence(topic, opts),
      };
    }

    const bridge = this.liveBridge;
    return {
      async publish(topic, input, opts) {
        buffer.push(async () => {
          await bridge.publish(topic, input, opts);
        });
        return { seq: 0, delivered: 0 };
      },
      async invalidate(topics, opts) {
        buffer.push(async () => {
          await bridge.invalidate(topics, opts);
        });
        return { seqs: {}, delivered: 0 };
      },
      presence: (topic, opts) => bridge.presence(topic, opts),
    };
  }

  private buildAuthCtx(user: LiveUser | null) {
    return {
      getUser: () => user,
      requireUser: () => {
        if (!user) {
          throw new AndromedusError("unauthorized", "Authentication required.", { status: 401 });
        }
        return user;
      },
    };
  }

  private buildStorageActionCtx(): FunctionStorageActionCtx {
    if (this.liveBridge.storage) {
      return this.liveBridge.storage;
    }
    const devStorage = this.storage;
    const toBytes = async (data: Uint8Array | ArrayBuffer | string | Blob): Promise<Uint8Array> => {
      if (data instanceof Uint8Array) return data;
      if (data instanceof ArrayBuffer) return new Uint8Array(data);
      if (typeof data === "string") return new TextEncoder().encode(data);
      if (typeof Blob !== "undefined" && data instanceof Blob) {
        return new Uint8Array(await data.arrayBuffer());
      }
      throw new AndromedusError("invalid", "Unsupported storage data input.");
    };
    return {
      async getUrl(storageId: string) {
        const meta = devStorage.storageGetMetadata(storageId);
        return meta ? `/storage/files/${encodeURIComponent(meta.storageId)}` : null;
      },
      async getMetadata(storageId: string): Promise<StorageFileMetadata | null> {
        return devStorage.storageGetMetadata(storageId);
      },
      async list(opts) {
        return devStorage.storageListFiles(opts);
      },
      async generateUploadUrl(opts) {
        const expiresIn = Math.max(10, Math.min(86_400, Math.floor(opts?.expiresInSeconds ?? 900)));
        const expiresAt = Date.now() + expiresIn * 1000;
        const token = `local_upload_${randomUUID().replace(/-/g, "")}`;
        return {
          uploadUrl: `/storage/upload?token=${encodeURIComponent(token)}`,
          token,
          expiresAt,
          maxBytes: opts?.maxBytes ?? 50 * 1024 * 1024,
        };
      },
      async delete(storageId: string) {
        return devStorage.storageDeleteFile(storageId);
      },
      async store(data, opts) {
        const bytes = await toBytes(data);
        const inferredContentType =
          opts?.contentType ??
          (typeof Blob !== "undefined" && data instanceof Blob && data.type
            ? data.type
            : typeof data === "string"
              ? "text/plain; charset=utf-8"
              : "application/octet-stream");
        return devStorage.storagePutFile({
          bytes,
          contentType: inferredContentType,
          access: opts?.access,
          metadata: opts?.metadata,
        });
      },
      async get(storageId: string) {
        return devStorage.storageGetFile(storageId);
      },
      async createMultipartUpload(opts) {
        return devStorage.storageCreateMultipart({
          contentType: opts.contentType,
          access: opts.access,
          metadata: opts.metadata,
          expiresAt: Date.now() + 24 * 60 * 60 * 1000,
        });
      },
      async uploadPart(uploadId, partNumber, data) {
        const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
        return devStorage.storageUploadPart(uploadId, partNumber, bytes);
      },
      async completeMultipartUpload(uploadId, parts) {
        return devStorage.storageCompleteMultipart(uploadId, parts);
      },
      async abortMultipartUpload(uploadId) {
        return devStorage.storageAbortMultipart(uploadId);
      },
    };
  }

  private buildStorageReader(actionCtx: FunctionStorageActionCtx): FunctionStorageReader {
    return {
      getUrl: (storageId, opts) => actionCtx.getUrl(storageId, opts),
      getMetadata: (storageId) => actionCtx.getMetadata(storageId),
      list: (opts) => actionCtx.list(opts),
    };
  }

  private buildStorageWriter(actionCtx: FunctionStorageActionCtx): FunctionStorageWriter {
    return {
      getUrl: (storageId, opts) => actionCtx.getUrl(storageId, opts),
      getMetadata: (storageId) => actionCtx.getMetadata(storageId),
      list: (opts) => actionCtx.list(opts),
      generateUploadUrl: (opts) => actionCtx.generateUploadUrl(opts),
      delete: (storageId) => actionCtx.delete(storageId),
    };
  }

  private buildActionCtx(user: LiveUser | null, runCompute?: ActionCtx["runCompute"]): Omit<ActionCtx, "runCompute"> {
    const fetchFn = this.fetchImpl as unknown as typeof fetch;
    return {
      auth: this.buildAuthCtx(user),
      state: this.liveBridge.state,
      live: this.buildLiveCtx(),
      scheduler: this.buildSchedulerCtx(),
      queues: this.liveBridge.queues,
      workflows: this.liveBridge.workflows,
      storage: this.buildStorageActionCtx(),
      env: { ...this.env },
      ai: { async generate() { throw new Error("No local AI provider configured."); } },
      email: { async send() { throw new Error("No local email provider configured."); } },
      fetch: fetchFn,
      ...(runCompute && { runCompute }),
      runQuery: async (ref: FunctionReference<any, any, any, any>, args?: any) => {
        const path = getFunctionPath(ref);
        const res = await this.runQuery(path, args ?? {}, { user, allowInternal: true });
        return res.value as any;
      },
      runMutation: async (ref: FunctionReference<any, any, any, any>, args?: any) => {
        const path = getFunctionPath(ref);
        const res = await this.runMutation(path, args ?? {}, { user, allowInternal: true });
        return res.value as any;
      },
      runAction: async (ref: FunctionReference<any, any, any, any>, args?: any) => {
        const path = getFunctionPath(ref);
        const res = await this.invokeAction(path, args ?? {}, { user, allowInternal: true }, runCompute);
        return res.value as any;
      },
    };
  }

  computeTarget(path: string, server: boolean): ComputeTarget | undefined {
    return server || this.functions.get(path)?.visibility === "public" ? this.computeTargets.get(path) : undefined;
  }

  private lookupFunction(
    path: string,
    expectedKind: FunctionKind,
    allowInternal: boolean,
  ): RegisteredFunction<any, any, any, any> {
    const cleanPath = getFunctionPath(path);
    const fn = this.functions.get(cleanPath);
    if (!fn) {
      throw new AndromedusError("not_found", `Function "${cleanPath}" not found.`, { status: 404 });
    }
    if (fn.computeCpuMs !== undefined) {
      throw new AndromedusError("invalid", "Use compute() or jobs.start() for a compute function.");
    }
    if (fn.kind !== expectedKind) {
      throw new AndromedusError(
        "invalid",
        `Function "${cleanPath}" is a ${fn.kind}, not a ${expectedKind}.`,
        { status: 400 },
      );
    }
    if (fn.visibility === "internal" && !allowInternal) {
      throw new AndromedusError(
        "forbidden",
        `Function "${cleanPath}" is internal and cannot be invoked publicly.`,
        { status: 403 },
      );
    }
    return fn;
  }

  // -------------------------------------------------------------------------
  // Function execution: Query, Mutation, Action, HttpAction
  // -------------------------------------------------------------------------

  async runQuery<T = unknown>(
    path: string,
    rawArgs: unknown = {},
    opts: FunctionCallOptions = {},
  ): Promise<BackendQueryResult<T>> {
    const start = Date.now();
    const user = opts.user ?? null;
    let fn: RegisteredFunction<any, any, any, any> | undefined;
    const readTables = new Set<string>();
    const recordedReads: RecordedReadOp[] = [];

    try {
      const cleanPath = getFunctionPath(path);
      fn =
        cleanPath === "@snapshot"
          ? ({
              kind: "query",
              visibility: "public",
              handler: (ctx: QueryCtx<any>, input: unknown) =>
                readSnapshot(input, async (target, params) => {
                  const child = this.lookupFunction(target, "query", opts.allowInternal ?? false);
                  const result = await child.handler(
                    ctx,
                    await validateArgs(child.argsValidator as any, params),
                  );
                  return validateReturn(child.returnsValidator as any, result);
                }),
            } as RegisteredFunction<any, any, any, any>)
          : this.lookupFunction(cleanPath, "query", opts.allowInternal ?? false);
      const args = await validateArgs(fn.argsValidator as any, rawArgs);

      const storageCtx = this.buildStorageActionCtx();
      const ctx: QueryCtx<any> = {
        db: createDatabaseReader(this.storage, readTables, recordedReads),
        auth: this.buildAuthCtx(user),
        state: this.liveBridge.state,
        live: this.buildLiveCtx(),
        scheduler: this.buildSchedulerCtx(),
        queues: this.liveBridge.queues,
        workflows: this.liveBridge.workflows,
        storage: this.buildStorageReader(storageCtx),
        env: { ...this.env },
      };

      const { value, reactivity } = await this.storage.appRunRead(async () => {
        const result = await fn!.handler(ctx, args);
        const value = (await validateReturn(fn!.returnsValidator as any, result)) as T;
        const principal = fn!.visibility === "internal" ? "internal" : queryPrincipal(user);
        const registration = inferReactivityRegistration(
          cleanPath,
          canonicalizeArgsKey([principal, args]),
          recordedReads,
          value,
        );
        const reactivity = this.reactivity.register({ ...registration, principal });
        reactivity.startSeq = this.storage.latestSeq("global", reactivity.subscriptionTopic);
        return { value, reactivity };
      });
      const durationMs = Date.now() - start;
      const tables = [...readTables].sort();

      this.recordLog({
        kind: "query",
        path: cleanPath,
        visibility: fn.visibility,
        userId: user?.id ?? null,
        durationMs,
        ok: true,
        tables,
      });

      return { value, tables, reactivity, durationMs };
    } catch (err) {
      const durationMs = Date.now() - start;
      this.recordLog({
        kind: "query",
        path,
        visibility: fn?.visibility,
        userId: user?.id ?? null,
        durationMs,
        ok: false,
        error: err instanceof Error ? err.message : String(err),
        errorCode: err instanceof AndromedusError || isAppError(err) ? err.code : "internal",
        tables: [...readTables].sort(),
      });
      throw err;
    }
  }

  async runMutation<T = unknown>(
    path: string,
    rawArgs: unknown = {},
    opts: FunctionCallOptions = {},
  ): Promise<BackendMutationResult<T>> {
    const start = Date.now();
    const user = opts.user ?? null;
    let fn: RegisteredFunction<any, any, any, any> | undefined;
    const readTables = new Set<string>();
    const writtenTables = new Set<string>();
    const rowChanges: RowChange[] = [];
    const rawSqlMutatedTables = new Set<string>();
    const pendingSideEffects: Array<() => Promise<void>> = [];

    try {
      fn = this.lookupFunction(path, "mutation", opts.allowInternal ?? false);
      const args = await validateArgs(fn.argsValidator as any, rawArgs);

      const liveCtx: FunctionLiveCtx = {
        publish: async (topic, input, routing) => {
          pendingSideEffects.push(async () => {
            await this.liveBridge.publish(topic, input, routing);
          });
          return { seq: 0, delivered: 0 };
        },
        invalidate: async (topics, routing) => {
          pendingSideEffects.push(async () => {
            await this.liveBridge.invalidate(topics, routing);
          });
          return { seqs: {}, delivered: 0 };
        },
        presence: (topic, routing) => this.liveBridge.presence(topic, routing),
      };

      const storageCtx = this.buildStorageActionCtx();
      const ctx: MutationCtx<any> = {
        db: createDatabaseWriter(
          this.storage,
          this.currentSchema,
          readTables,
          writtenTables,
          rowChanges,
          rawSqlMutatedTables,
        ),
        auth: this.buildAuthCtx(user),
        state: this.liveBridge.state,
        live: liveCtx,
        scheduler: this.buildSchedulerCtx(pendingSideEffects),
        queues: this.liveBridge.queues,
        workflows: this.liveBridge.workflows,
        storage: this.buildStorageWriter(storageCtx),
        env: { ...this.env },
      };

      // The storage transaction serializes room commands too. Install the
      // new volatile state only after commit, before releasing its lock.
      const rooms = this.rooms;
      const votes = this.votes;
      let pool = rooms;
      let roomKey: string | undefined;
      let signed = false;
      let publishRoom: (() => void) | undefined;
      const sessionProof = (target: string, g: Omit<DirectGrant, "proof">) =>
        createHmac("sha256", this.sessionIdentity.signingSecret).update(JSON.stringify([
          "andromedus/direct/key/v1", this.sessionIdentity.projectId, "global", target, g.actor, g.publicKey, g.expiresAt,
        ])).digest("base64url");
      Object.assign(ctx, {
        __session: {
          subtle: webcrypto.subtle,
          grant: async (target: string, publicKey: string) => {
            if (!user?.id || user.id.length > 256 || !target || target.length > 256 ||
                !/^[A-Za-z0-9_-]{87}$/.test(publicKey)) throw Error("Invalid session key");
            const exp = user.claims?.exp;
            const expiresAt = Math.min(Date.now() + 900_000, typeof exp === "number" ? Math.floor(exp * 1000) : Infinity);
            if (!Number.isSafeInteger(expiresAt) || expiresAt <= Date.now()) throw Error("Session expired");
            const g = { actor: user.id, publicKey, expiresAt };
            return { ...g, proof: sessionProof(target, g) };
          },
          verify: async (grants: (DirectGrant | null)[]) => {
            if (signed || roomKey || !user || writtenTables.size || rawSqlMutatedTables.size ||
                pendingSideEffects.length || !grants.length || grants.length > 128 || grants.length % 2)
              throw Error("Invalid session grants");
            signed = true;
            const now = Date.now();
            const valid = grants.map(g => !!g && g.expiresAt > now && g.expiresAt <= now + 900_000 &&
              /^[A-Za-z0-9_-]{43}$/.test(g.proof) &&
              timingSafeEqual(Buffer.from(g.proof), Buffer.from(sessionProof(path, g))));
            return { valid, now, projectId: this.sessionIdentity.projectId, hub: "global", path };
          },
          digest: (claim: string) => createHash("sha256").update(claim).digest("hex"),
          read: async (room: string, _hub: string, receipt?: boolean | "batch") => {
            if (signed || roomKey || !user) throw Error("Invalid session invocation");
            if (receipt === "batch") pool = votes;
            roomKey = JSON.stringify([path, room]);
            const slot = pool.get(roomKey);
            const now = Date.now();
            return { now, path, hub: "global", data: slot && slot.until > now ? slot.data : null };
          },
          write: async (data: string | null, until: number) => {
            const key = roomKey;
            if (!key || publishRoom) throw Error("Invalid session write");
            if (until && until <= Date.now()) throw Error("Session expired");
            const capacity = pool === votes ? 256 : 128;
            if (data && !pool.has(key) && pool.size >= capacity) {
              for (const [id, entry] of pool) if (entry.until <= Date.now()) pool.delete(id);
              if (pool.size >= capacity) throw Error("Session capacity exhausted");
            }
            publishRoom = () => { if (data === null) pool.delete(key); else pool.set(key, { data, until }); };
          },
        },
      });

      // Execute handler + return validation + atomic change_log append inside one DB transaction.
      // If anything throws, DB & dev_change_log roll back and ZERO WS deltas / invalidations are emitted!
      let commitSeq = 0;
      const value = await this.storage.appRunInTransaction(async () => {
        const rawResult = await fn!.handler(ctx, args);
        const validated = (await validateReturn(fn!.returnsValidator as any, rawResult)) as T;
        if (rowChanges.length > 0) {
          const recorded = this.storage.appRecordChanges(rowChanges, { source: "mutation" });
          commitSeq = recorded.commitSeq;
        } else {
          commitSeq = this.storage.appGetChangeLogStatus().latestSeq;
        }
        if ((roomKey || signed) && rooms !== this.rooms) throw Error("Session deployment changed");
        return validated;
      }, () => publishRoom?.());

      // Transaction committed!
      // 1. Flush buffered ctx.live.publish / ctx.live.invalidate / ctx.scheduler calls.
      for (const effect of pendingSideEffects) {
        await effect();
      }

      // 2. Dispatch fine-grained row-diff deltas & targeted invalidations.
      this.reactivity.pruneExpired();
      let deltaCount = 0;
      let invalidationCount = 0;
      const invalidatedSubTopics = new Set<string>();

      if (rowChanges.length > 0) {
        const plan = this.reactivity.matchChanges(rowChanges, commitSeq);
        for (const delta of plan.deltas) {
          await this.liveBridge.publish(delta.topic, {
            event: ROW_DIFF_EVENT,
            payload: delta.payload,
          });
          deltaCount += 1;
        }
        for (const topic of plan.invalidations) {
          if (!invalidatedSubTopics.has(topic)) {
            invalidatedSubTopics.add(topic);
            await this.liveBridge.invalidate([topic]);
            invalidationCount += 1;
          }
        }
      }

      // 3. Conservatively invalidate reactive subscriptions touching tables mutated via raw ctx.db.sql(...).
      for (const table of rawSqlMutatedTables) {
        for (const sub of this.reactivity.getSubscriptionsForTable(table)) {
          if (!invalidatedSubTopics.has(sub.subscriptionTopic)) {
            invalidatedSubTopics.add(sub.subscriptionTopic);
            await this.liveBridge.invalidate([sub.subscriptionTopic]);
            invalidationCount += 1;
          }
        }
      }

      // 4. Emit legacy Phase 2 `__fn:table:<table>` invalidations for full backwards compatibility.
      const invalidatedTables = [...writtenTables].sort();
      if (invalidatedTables.length > 0) {
        await this.liveBridge.invalidate(
          invalidatedTables.map((t) => `${TABLE_TOPIC_PREFIX}${t}`),
        );
      }

      const durationMs = Date.now() - start;
      this.recordLog({
        kind: "mutation",
        path,
        visibility: fn.visibility,
        userId: user?.id ?? null,
        durationMs,
        ok: true,
        tables: invalidatedTables,
      });

      return {
        value,
        invalidatedTables,
        commitSeq,
        deltaCount,
        invalidationCount,
        durationMs,
      };
    } catch (err) {
      const durationMs = Date.now() - start;
      this.recordLog({
        kind: "mutation",
        path,
        visibility: fn?.visibility,
        userId: user?.id ?? null,
        durationMs,
        ok: false,
        error: err instanceof Error ? err.message : String(err),
        errorCode: err instanceof AndromedusError || isAppError(err) ? err.code : "internal",
        tables: [...writtenTables].sort(),
      });
      throw err;
    }
  }

  async runAction<T = unknown>(
    path: string,
    rawArgs: unknown = {},
    opts: FunctionCallOptions & { hub?: string } = {},
  ): Promise<BackendActionResult<T>> {
    // Nested actions share their original caller and invocation lifetime.
    // Permission to look up an internal action is not server authentication.
    const userId = opts.user?.id ?? null;
    const targets = this.computeTargets;
    const deadline = Date.now() + 5000;
    let controller: AbortController | undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let closed = false;
    let calls = 0;
    let pending = 0;
    const runCompute: ActionCtx["runCompute"] = async (ref, ...args) => {
      if (opts.hub && opts.hub !== "global") throw new AndromedusError("invalid", "Compute requires the global hub.");
      if (!userId && !opts.allowInternal) throw new AndromedusError("unauthorized", "Sign in to use compute.");
      if (!this.liveBridge.runCompute || closed || Date.now() >= deadline)
        throw new AndromedusError("unavailable", "Compute unavailable or action closed.");
      if (targets !== this.computeTargets) throw new AndromedusError("conflict", "Compute deployment changed.");
      if (++calls > 8) throw new AndromedusError("limit_exceeded", "Too many compute calls.");
      if (!controller) {
        controller = new AbortController();
        timer = setTimeout(() => controller?.abort(), deadline - Date.now());
      }
      pending++;
      try {
        return await this.liveBridge.runCompute(getFunctionPath(ref), args[0] ?? {}, userId, controller.signal) as any;
      } finally {
        pending--;
      }
    };
    try {
      const result = await this.invokeAction<T>(path, rawArgs, opts, runCompute);
      if (pending) throw new AndromedusError("invalid", "Await compute calls before returning from an action.");
      return result;
    } finally {
      closed = true;
      clearTimeout(timer);
      controller?.abort();
    }
  }

  private async invokeAction<T = unknown>(
    path: string,
    rawArgs: unknown,
    opts: FunctionCallOptions,
    runCompute?: ActionCtx["runCompute"],
  ): Promise<BackendActionResult<T>> {
    const start = Date.now();
    const user = opts.user ?? null;
    let fn: RegisteredFunction<any, any, any, any> | undefined;

    try {
      fn = this.lookupFunction(path, "action", opts.allowInternal ?? false);
      const args = await validateArgs(fn.argsValidator as any, rawArgs);
      const ctx = this.buildActionCtx(user, runCompute);

      const rawResult = await fn.handler(ctx, args);
      const value = (await validateReturn(fn.returnsValidator as any, rawResult)) as T;
      const durationMs = Date.now() - start;

      this.recordLog({
        kind: "action",
        path,
        visibility: fn.visibility,
        userId: user?.id ?? null,
        durationMs,
        ok: true,
      });

      return { value, durationMs };
    } catch (err) {
      const durationMs = Date.now() - start;
      this.recordLog({
        kind: "action",
        path,
        visibility: fn?.visibility,
        userId: user?.id ?? null,
        durationMs,
        ok: false,
        error: err instanceof Error ? err.message : String(err),
        errorCode: err instanceof AndromedusError || isAppError(err) ? err.code : "internal",
      });
      throw err;
    }
  }

  async runHttpAction(
    pathname: string,
    request: Request,
    opts: { user?: LiveUser | null } = {},
  ): Promise<Response> {
    const start = Date.now();
    const user = opts.user ?? null;
    const method = request.method.toUpperCase();
    const logPath = `${method} ${pathname}`;

    if (!this.currentHttpRouter) {
      return new Response(
        JSON.stringify({ error: "not_found", message: "No HTTP router configured." }),
        { status: 404, headers: { "content-type": "application/json" } },
      );
    }

    const match = this.currentHttpRouter.match(method, pathname);
    if (!match) {
      return new Response(
        JSON.stringify({
          error: "not_found",
          message: `No HTTP route matched ${method} ${pathname}.`,
        }),
        { status: 404, headers: { "content-type": "application/json" } },
      );
    }

    try {
      const ctx: HttpActionCtx = {
        ...this.buildActionCtx(user),
        params: match.params,
      };
      const response = await match.route.handler.handler(ctx, request);
      const durationMs = Date.now() - start;

      this.recordLog({
        kind: "httpAction",
        path: logPath,
        visibility: "public",
        userId: user?.id ?? null,
        durationMs,
        ok: response.status < 500,
      });

      return response;
    } catch (err) {
      const durationMs = Date.now() - start;
      const norm = normalizeFunctionError(err);
      this.recordLog({
        kind: "httpAction",
        path: logPath,
        visibility: "public",
        userId: user?.id ?? null,
        durationMs,
        ok: false,
        error: norm.message,
        errorCode: norm.code,
      });

      return new Response(
        JSON.stringify({
          error: norm.code,
          message: norm.message,
          ...(norm.details !== undefined ? { details: norm.details } : {}),
        }),
        {
          status: norm.status,
          headers: { "content-type": "application/json" },
        },
      );
    }
  }

  /**
   * Dispatch a scheduled function (called from `ctx.scheduler.runAfter`/`runAt` or crons).
   */
  async runScheduledFunction(path: string, args: Record<string, unknown> = {}): Promise<unknown> {
    const cleanPath = getFunctionPath(path);
    const fn = this.functions.get(cleanPath);
    if (!fn) {
      throw new AndromedusError("not_found", `Scheduled function "${cleanPath}" not found.`, {
        status: 404,
      });
    }
    if (fn.kind === "mutation") {
      const res = await this.runMutation(cleanPath, args, { user: null, allowInternal: true });
      return res.value;
    }
    if (fn.kind === "action") {
      const res = await this.runAction(cleanPath, args, { user: null, allowInternal: true });
      return res.value;
    }
    const res = await this.runQuery(cleanPath, args, { user: null, allowInternal: true });
    return res.value;
  }

  /**
   * Run any declared cron jobs whose scheduled execution time is <= `nowMs`.
   */
  async runDueCrons(nowMs = Date.now()): Promise<number> {
    let ran = 0;
    for (const cron of this.currentCrons) {
      const nextAt = this.cronNextRunAt.get(cron.name);
      if (nextAt === undefined || nextAt > nowMs) continue;
      this.cronNextRunAt.set(cron.name, computeNextCronRun(cron.schedule, nowMs));
      ran += 1;
      const start = Date.now();
      try {
        await this.runScheduledFunction(cron.functionPath, cron.args);
        this.recordLog({
          kind: "cron",
          path: cron.name,
          visibility: "internal",
          userId: null,
          durationMs: Date.now() - start,
          ok: true,
        });
      } catch (err) {
        this.recordLog({
          kind: "cron",
          path: cron.name,
          visibility: "internal",
          userId: null,
          durationMs: Date.now() - start,
          ok: false,
          error: err instanceof Error ? err.message : String(err),
          errorCode: err instanceof AndromedusError || isAppError(err) ? err.code : "internal",
        });
      }
    }
    return ran;
  }

  /**
   * Manually trigger a declared cron job by name.
   */
  async triggerCron(name: string): Promise<unknown> {
    const cron = this.currentCrons.find((c) => c.name === name);
    if (!cron) {
      throw new AndromedusError("not_found", `Cron job "${name}" not found.`, { status: 404 });
    }
    const start = Date.now();
    try {
      const value = await this.runScheduledFunction(cron.functionPath, cron.args);
      this.recordLog({
        kind: "cron",
        path: cron.name,
        visibility: "internal",
        userId: null,
        durationMs: Date.now() - start,
        ok: true,
      });
      return value;
    } catch (err) {
      this.recordLog({
        kind: "cron",
        path: cron.name,
        visibility: "internal",
        userId: null,
        durationMs: Date.now() - start,
        ok: false,
        error: err instanceof Error ? err.message : String(err),
        errorCode: err instanceof AndromedusError || isAppError(err) ? err.code : "internal",
      });
      throw err;
    }
  }

  /**
   * Execute a locally declared `defineQueue` consumer directly for a message.
   */
  async runQueueConsumer(queueName: string, message: QueueMessage<unknown>): Promise<void> {
    const entry = this.queues.get(queueName);
    if (!entry) {
      throw new AndromedusError("not_found", `Queue consumer "${queueName}" not found.`, {
        status: 404,
      });
    }
    const start = Date.now();
    try {
      const validatedBody = entry.def.argsValidator
        ? await validateReturn(entry.def.argsValidator as any, message.body)
        : message.body;
      const ctx = this.buildActionCtx(null);
      await entry.def.handler(ctx, { ...message, body: validatedBody });
      this.recordLog({
        kind: "queue",
        path: entry.name,
        visibility: "internal",
        userId: null,
        durationMs: Date.now() - start,
        ok: true,
      });
    } catch (err) {
      this.recordLog({
        kind: "queue",
        path: entry.name,
        visibility: "internal",
        userId: null,
        durationMs: Date.now() - start,
        ok: false,
        error: err instanceof Error ? err.message : String(err),
        errorCode: err instanceof AndromedusError || isAppError(err) ? err.code : "internal",
      });
      throw err;
    }
  }

  hasQueueConsumer(queueName: string): boolean {
    return this.queues.has(queueName);
  }

  /**
   * Build a durable `WorkflowStepCtx` (including `step.dispatchExternal`) for a workflow instance.
   */
  createWorkflowStepCtx(instanceId: string): WorkflowStepCtx {
    const hub = `wf:${instanceId}`;
    const devStorage = this.storage;
    const bridge = this.liveBridge;
    const fetchFn = this.fetchImpl;

    return {
      async sendToShard() {
        throw new Error("Shard handoff requires a hosted project with multiple shards and a signed queue webhook.");
      },
      async do<T>(name: string, fn: () => Promise<T> | T): Promise<T> {
        const existing = devStorage.workflowGetStep(hub, instanceId, name);
        if (existing?.status === "completed") {
          return (existing.output !== null ? JSON.parse(existing.output) : undefined) as T;
        }
        if (existing?.status === "failed") {
          throw new AndromedusError("internal", existing.error ?? `Workflow step "${name}" failed.`);
        }
        const startedAt = Date.now();
        const attempt = (existing?.attempts ?? 0) + 1;
        devStorage.workflowUpsertStep({
          hub,
          instanceId,
          stepName: name,
          kind: "do",
          status: "running",
          attempts: attempt,
          output: null,
          error: null,
          startedAt,
          completedAt: null,
          durationMs: null,
        });
        try {
          const result = await fn();
          const completedAt = Date.now();
          devStorage.workflowUpsertStep({
            hub,
            instanceId,
            stepName: name,
            kind: "do",
            status: "completed",
            attempts: attempt,
            output: result === undefined ? null : JSON.stringify(result),
            error: null,
            startedAt,
            completedAt,
            durationMs: Math.max(0, completedAt - startedAt),
          });
          return result;
        } catch (err) {
          const completedAt = Date.now();
          const msg = err instanceof Error ? err.message : String(err);
          devStorage.workflowUpsertStep({
            hub,
            instanceId,
            stepName: name,
            kind: "do",
            status: "failed",
            attempts: attempt,
            output: null,
            error: msg,
            startedAt,
            completedAt,
            durationMs: Math.max(0, completedAt - startedAt),
          });
          throw err;
        }
      },

      async sleep(name: string, durationMs: number): Promise<void> {
        const now = Date.now();
        const wakeAt = now + Math.max(0, Math.floor(durationMs));
        devStorage.workflowUpsertStep({
          hub,
          instanceId,
          stepName: name,
          kind: "sleep",
          status: "completed",
          attempts: 1,
          output: JSON.stringify({ wakeAt }),
          error: null,
          startedAt: now,
          completedAt: now,
          durationMs: 0,
        });
      },

      async sleepUntil(name: string, timestamp: Date | number): Promise<void> {
        const wakeAt = timestamp instanceof Date ? timestamp.getTime() : timestamp;
        const now = Date.now();
        devStorage.workflowUpsertStep({
          hub,
          instanceId,
          stepName: name,
          kind: "sleepUntil",
          status: "completed",
          attempts: 1,
          output: JSON.stringify({ wakeAt }),
          error: null,
          startedAt: now,
          completedAt: now,
          durationMs: 0,
        });
      },

      async waitForEvent<T = unknown>(name: string, opts: { type: string; timeoutMs?: number }): Promise<T> {
        const now = Date.now();
        const timeoutAt = opts.timeoutMs !== undefined ? now + Math.max(0, Math.floor(opts.timeoutMs)) : null;
        devStorage.workflowUpsertStep({
          hub,
          instanceId,
          stepName: name,
          kind: "waitForEvent",
          status: "waiting",
          attempts: 1,
          output: null,
          error: null,
          startedAt: now,
          completedAt: null,
          durationMs: null,
        });
        devStorage.workflowUpdate(hub, instanceId, {
          status: "waiting",
          waitingEventType: opts.type,
          waitingStepName: name,
          waitingTimeoutAt: timeoutAt,
          updatedAt: now,
        });
        return undefined as unknown as T;
      },

      async dispatchExternal<T = unknown>(
        name: string,
        opts: WorkflowExternalStepOptions,
      ): Promise<T> {
        const existing = devStorage.workflowGetStep(hub, instanceId, name);
        if (existing?.status === "completed") {
          return (existing.output !== null ? JSON.parse(existing.output) : undefined) as T;
        }
        if (existing?.status === "failed") {
          throw new AndromedusError("internal", existing.error ?? `External workflow step "${name}" failed.`);
        }

        if (bridge.dispatchExternal) {
          const dispatched = await bridge.dispatchExternal(instanceId, name, opts);
          const afterStep = devStorage.workflowGetStep(hub, instanceId, name);
          if (afterStep?.status === "completed") {
            return (afterStep.output !== null ? JSON.parse(afterStep.output) : undefined) as T;
          }
          if (afterStep?.status === "failed") {
            throw new AndromedusError(
              "internal",
              afterStep.error ?? `External workflow step "${name}" failed.`,
            );
          }
          return dispatched as unknown as T;
        }

        const now = Date.now();
        const attempt = (existing?.attempts ?? 0) + 1;
        const timeoutAt =
          opts.timeoutMs !== undefined ? now + Math.max(1_000, Math.floor(opts.timeoutMs)) : now + 30 * 60_000;
        const callbackToken = `local_cb_${randomUUID().replace(/-/g, "")}`;
        const callbackUrl = `/workflows/${encodeURIComponent(instanceId)}/callback/${encodeURIComponent(name)}`;

        devStorage.workflowUpsertStep({
          hub,
          instanceId,
          stepName: name,
          kind: "external",
          status: "waiting_callback",
          attempts: attempt,
          output: null,
          error: null,
          startedAt: now,
          completedAt: null,
          durationMs: null,
        });
        devStorage.workflowUpdate(hub, instanceId, {
          status: "waiting",
          wakeAt: timeoutAt,
          waitingEventType: `external:${name}`,
          waitingStepName: name,
          waitingTimeoutAt: timeoutAt,
          updatedAt: now,
        });

        const res = await fetchFn(opts.url, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            ...(opts.headers ?? {}),
          },
          body: JSON.stringify({
            workflowId: instanceId,
            stepName: name,
            payload: opts.payload ?? null,
            callbackUrl,
            callbackToken,
            attempt,
          }),
        });
        if (!res.ok) {
          const errMsg = `External compute target returned HTTP ${res.status}.`;
          devStorage.workflowUpsertStep({
            hub,
            instanceId,
            stepName: name,
            kind: "external",
            status: "failed",
            attempts: attempt,
            output: null,
            error: errMsg,
            startedAt: now,
            completedAt: Date.now(),
            durationMs: Math.max(0, Date.now() - now),
          });
          throw new AndromedusError("unavailable", errMsg, { status: 503 });
        }

        const afterStep = devStorage.workflowGetStep(hub, instanceId, name);
        if (afterStep?.status === "completed") {
          return (afterStep.output !== null ? JSON.parse(afterStep.output) : undefined) as T;
        }
        return {
          workflowId: instanceId,
          stepName: name,
          callbackUrl,
          callbackToken,
          status: "waiting_callback",
          timeoutAt,
        } as unknown as T;
      },
    };
  }

  /**
   * Execute a locally declared `defineWorkflow` handler for a workflow instance.
   */
  async runWorkflow<T = unknown>(
    workflowName: string,
    instanceId: string,
    rawParams: unknown = {},
  ): Promise<T> {
    const entry = this.workflows.get(workflowName);
    if (!entry) {
      throw new AndromedusError("not_found", `Workflow "${workflowName}" not found.`, { status: 404 });
    }
    const start = Date.now();
    try {
      const params = await validateArgs(entry.def.argsValidator as any, rawParams);
      const ctx: WorkflowRunCtx = {
        ...this.buildActionCtx(null),
        instanceId,
        step: this.createWorkflowStepCtx(instanceId),
      };
      const rawResult = await entry.def.handler(ctx, params);
      const value = (await validateReturn(entry.def.returnsValidator as any, rawResult)) as T;
      this.recordLog({
        kind: "workflow",
        path: entry.name,
        visibility: "internal",
        userId: null,
        durationMs: Date.now() - start,
        ok: true,
      });
      return value;
    } catch (err) {
      this.recordLog({
        kind: "workflow",
        path: entry.name,
        visibility: "internal",
        userId: null,
        durationMs: Date.now() - start,
        ok: false,
        error: err instanceof Error ? err.message : String(err),
        errorCode: err instanceof AndromedusError || isAppError(err) ? err.code : "internal",
      });
      throw err;
    }
  }

  // -------------------------------------------------------------------------
  // File Watcher & Hot Reload
  // -------------------------------------------------------------------------

  startWatching(): void {
    if (this.closed || !existsSync(this.functionsDir)) return;

    const shouldIgnore = (filename: string | null): boolean => {
      if (!filename) return false;
      const normalized = filename.replace(/\\/g, "/");
      if (normalized === "_generated" || normalized.startsWith("_generated/") || normalized.includes("/_generated/")) {
        return true;
      }
      if (normalized.startsWith(".") || normalized.includes("/.")) return true;
      if (normalized.includes("node_modules/")) return true;
      if (/\.test\.[^.]+$/i.test(normalized) || /\.spec\.[^.]+$/i.test(normalized)) return true;
      return false;
    };

    const flushReload = () => {
      this.watchTimer = null;
      if (this.closed) return;
      const changedFiles = [...this.pendingWatchFiles].sort();
      this.pendingWatchFiles.clear();

      const task = async () => {
        if (this.closed) return;
        try {
          runCodegen(this.functionsDir);
          const manifest = await this.load();
          try {
            await this.liveBridge.publish("__fn:reload", {
              event: "functions.reloaded",
              payload: {
                version: manifest.version,
                reloadedAt: manifest.reloadedAt,
                changedFiles,
                errors: manifest.errors,
              },
            });
          } catch {
            // Best-effort live reload notification
          }
          this.onReload?.({ manifest, changedFiles });
        } catch {
          // Reload errors are captured on manifest / logs; keep watcher alive
        }
      };

      this.reloadChain = this.reloadChain.then(task, task);
    };

    const schedule = (name: string | null) => {
      if (name) this.pendingWatchFiles.add(name.split(sep).join("/"));
      if (this.watchTimer) clearTimeout(this.watchTimer);
      this.watchTimer = setTimeout(flushReload, this.debounceMs);
      this.watchTimer.unref?.();
    };

    if (!this.watcher) {
      try {
        this.watcher = watch(this.functionsDir, { recursive: true }, (_eventType, name) => {
          if (!shouldIgnore(name)) schedule(name);
        });
        this.watcher.unref?.();
      } catch {
        // Fall back gracefully if OS does not support recursive fs.watch
        this.watcher = null;
      }
    }

    // Watch directories so atomic saves keep working, but only react to
    // imported modules. Never recursively watch the entire application.
    const dirs = new Set(Array.from(this.sharedFiles, file => dirname(file)));
    for (const [dir, watcher] of this.sharedWatchers) {
      if (dirs.has(dir)) continue;
      watcher.close();
      this.sharedWatchers.delete(dir);
    }
    for (const dir of dirs) {
      if (this.sharedWatchers.has(dir)) continue;
      try {
        const watcher = watch(dir, (_eventType, name) => {
          if (!name) return;
          const file = join(dir, name);
          if (this.sharedFiles.has(file)) schedule(relative(this.functionsDir, file));
        });
        watcher.unref?.();
        this.sharedWatchers.set(dir, watcher);
      } catch {
        // A candidate index directory may not exist.
      }
    }
  }

  stopWatching(): void {
    for (const watcher of this.sharedWatchers.values()) watcher.close();
    this.sharedWatchers.clear();
    if (this.watchTimer) {
      clearTimeout(this.watchTimer);
      this.watchTimer = null;
    }
    if (this.watcher) {
      try {
        this.watcher.close();
      } catch {
        // Ignore close error
      }
      this.watcher = null;
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.stopWatching();
    const buildRoot = join(this.cwd, ".andromedus", ".build");
    if (existsSync(buildRoot)) {
      try {
        rmSync(buildRoot, { recursive: true, force: true });
      } catch {
        // Ignore cleanup errors
      }
    }
  }
}

export function createBackendRuntime(options: BackendRuntimeOptions): BackendRuntime {
  return new BackendRuntime(options);
}
