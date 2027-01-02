#!/usr/bin/env node
import { buildFrontend, callEdge, projectFetch, stageAssets, type AppTarget, type Release } from "./hosting.js";
import { managedProviders, hostingEnabled, type ManagedAuth } from "./launch-config.js";
import { parseLocationHint, provisionCloudSandbox } from "./sandbox.js";
export { solveSandboxPowChallenge } from "./sandbox.js";
import { createApp, starterAccess, type StarterAuth } from "./starter.js";
import { fork } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import {
  watch,
  chmodSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { open } from "node:fs/promises";
import { basename, dirname, extname, isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  DEFAULT_FUNCTIONS_DIR,
  resolveFunctionsDir,
  runCodegen,
  scaffoldBackendProject,
} from "./codegen.js";
import {
  collectAllStageFiles,
  stageAndLoadFunctions,
  type BackendCronManifestEntry,
  type BackendFunctionManifestEntry,
  type BackendHttpRouteManifestEntry,
  type BackendManifest,
  type BackendQueueManifestEntry,
  type BackendReloadInfo,
  type BackendWorkflowManifestEntry,
  type StageAndLoadResult,
} from "./dev-functions.js";
import {
  detectProjectFrameworks,
  ensureAndromedusGitignore,
  loadOrCreateLocalCredentials,
  sanitizeProjectSlug,
  startLocalDevServer,
  writeAndromedusEnvFile,
  type DetectedFramework,
  type LocalDevCredentials,
  type LocalDevServer,
  type LocalDevServerOptions,
  type WriteAndromedusEnvFileOptions,
  type WriteAndromedusEnvFileResult,
} from "./dev-server.js";
import {
  createDevStorage,
  resolveJsonFallbackPath,
  suppressNodeSqliteExperimentalWarning,
  type DevExportSnapshot,
} from "./dev-storage.js";
import {
  attachPostgresOutboxTriggersSql,
  generatePostgresFullSetupSql,
  generatePostgresOutboxSql,
  generatePostgresPublicationSql,
  type PostgresTablesInput,
} from "./postgres.js";
import {
  compileSchemaSql,
  diffSchemas,
  validateSchemaCompatibility,
  type SchemaDefinition,
  type SchemaSnapshot,
  type SqlDialect,
  type TableSnapshot,
} from "./schema.js";
import {
  AndromedusServer,
  createClientToken,
  createLiveServer,
  type AndromedusStorageClient,
  type ApplySchemaOptions,
  type ApplySchemaResult,
  type FetchLike,
  type FunctionLogEntry,
  type RuntimeSchemaSnapshot,
} from "./server.js";
import { AndromedusError, type LiveRoutingOptions, type StorageAccess } from "./types.js";

export {
  detectProjectFrameworks,
  ensureAndromedusGitignore,
  loadOrCreateLocalCredentials,
  sanitizeProjectSlug,
  startLocalDevServer,
  writeAndromedusEnvFile,
  type DetectedFramework,
  type LocalDevCredentials,
  type LocalDevServer,
  type LocalDevServerOptions,
  type WriteAndromedusEnvFileOptions,
  type WriteAndromedusEnvFileResult,
};

const DEFAULT_EDGE_URL = "https://api.andromedus.dev";
const DEFAULT_CONTROL_URL = "https://andromedus.dev";
const CONSOLE_URL = "https://andromedus.dev";
const CLI_VERSION = "0.27.0";
suppressNodeSqliteExperimentalWarning();

const ENV_KEY_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

const BOOLEAN_FLAGS = new Set([
  "apply",
  "no-ingest",
  "linked",
  "help",
  "version",
  "json",
  "force",
  "cloud",
  "app",
  "allow-build",
  "allow-production",
  "allow-diagnostics",
  "deep",
  "production",
  "private",
  "public",
  "plan",
  "status",
  "approval-only",
  "device",
  "allow-local",
  "allow-local-calls",
  "local",
  "fix",
  "detect",
  "last-failure",
  "follow",
  "start",
  "share",
  "no-spa",
  "no-dashboard",
  "local-only",
  "new",
  "no-env",
  "reset",
  "strict-port",
  "backend",
  "check",
  "once",
  "no-watch",
  "errors",
  "reveal",
  "dry-run",
  "all",
  "outbox",
  "wal",
  "full",
  "allow-breaking",
]);

export interface AndromedusConfigFile {
  auth?: StarterAuth | ManagedAuth;
  hosting?: { enabled: boolean };
  access?: "private" | "organization" | "admin" | "public";
  deployApp?: boolean;
  storage?: "auto" | "r2";
  url?: string;
  project?: string;
  functionsDir?: string;
}

export interface CloudSandboxProject {
  id: string;
  slug: string;
  name: string;
  endpointUrl?: string;
  edgeUrl?: string;
  isAnonymous?: boolean;
  expiresAt?: string | null;
  claimedAt?: string | null;
}

export interface CloudSandboxCredentials {
  publishableKey: string;
  secretKey: string;
  signingSecret: string;
}

export interface CloudSandboxClaim {
  token: string;
  url: string;
  expiresAt?: string | null;
}

export interface CloudSandboxRecord {
  controlUrl: string;
  status?: string;
  project: CloudSandboxProject;
  credentials: CloudSandboxCredentials;
  claim: CloudSandboxClaim;
  limits?: Record<string, unknown>;
  createdAt?: string;
}

export interface PreviewRecord {
  branch: string;
  slug: string;
  createdAt: string;
  dbPath: string;
  envPath: string;
  cloud: boolean;
  cloudSandbox?: CloudSandboxRecord | null;
}

interface ClaimStatusResponse {
  disconnectPending?: boolean;
  status?: string;
  project?: Partial<CloudSandboxProject>;
  projectSlug?: string;
  claim?: Partial<CloudSandboxClaim>;
  claimUrl?: string;
  url?: string;
  expiresAt?: string | null;
  claimedAt?: string | null;
  error?: string;
  message?: string;
}

export interface CliIo {
  stdout: (line: string) => void;
  stderr: (line: string) => void;
  cwd: string;
  env: Record<string, string | undefined>;
  fetch?: FetchLike;
  /** Optional abort signal for stopping `andromedus dev` cleanly in tests or wrappers. */
  signal?: AbortSignal;
}

interface ParsedArgs {
  positionals: string[];
  flags: Record<string, string | boolean>;
}

function isNegativeNumber(token: string): boolean {
  return /^-(?:\d+\.?\d*|\.\d+)$/.test(token);
}

export function parseArgs(argv: readonly string[]): ParsedArgs {
  const positionals: string[] = [];
  const flags: Record<string, string | boolean> = {};

  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i]!;
    if (token === "--") {
      positionals.push(...argv.slice(i + 1));
      break;
    }
    if (token.startsWith("--")) {
      const eq = token.indexOf("=");
      if (eq !== -1) {
        flags[token.slice(2, eq)] = token.slice(eq + 1);
      } else {
        const key = token.slice(2);
        const next = argv[i + 1];
        if (!BOOLEAN_FLAGS.has(key) && next !== undefined && (!next.startsWith("-") || isNegativeNumber(next))) {
          flags[key] = next;
          i += 1;
        } else {
          flags[key] = true;
        }
      }
    } else if (token.startsWith("-") && token.length === 2 && !isNegativeNumber(token)) {
      const short = token.slice(1);
      const mapped =
        short === "h"
          ? "help"
          : short === "v"
            ? "version"
            : short === "p"
              ? "project"
              : short === "u"
                ? "url"
                : short;
      const next = argv[i + 1];
      if (!BOOLEAN_FLAGS.has(mapped) && next !== undefined && (!next.startsWith("-") || isNegativeNumber(next))) {
        flags[mapped] = next;
        i += 1;
      } else {
        flags[mapped] = true;
      }
    } else {
      positionals.push(token);
    }
  }

  return { positionals, flags };
}

function flagString(flags: Record<string, string | boolean>, key: string): string | undefined {
  const value = flags[key];
  return typeof value === "string" && value.trim() ? value.trim() : undefined;
}

function envString(env: Record<string, string | undefined>, key: string): string | undefined {
  const value = env[key];
  return typeof value === "string" && value.trim() ? value.trim() : undefined;
}

export function parseDotEnv(content: string): Record<string, string> {
  const result: Record<string, string> = {};
  const lines = content.split(/\r?\n/);

  for (const rawLine of lines) {
    let line = rawLine.trim();
    if (!line || line.startsWith("#")) continue;
    if (/^export\s+/.test(line)) {
      line = line.replace(/^export\s+/, "").trim();
    }
    const eq = line.indexOf("=");
    if (eq <= 0) continue;

    const key = line.slice(0, eq).trim();
    if (!ENV_KEY_RE.test(key)) continue;

    const rawVal = line.slice(eq + 1).trim();
    let value: string;

    if (rawVal.startsWith("\"")) {
      let out = "";
      let i = 1;
      while (i < rawVal.length) {
        const ch = rawVal[i]!;
        if (ch === "\\" && i + 1 < rawVal.length) {
          const next = rawVal[i + 1]!;
          if (next === "n") out += "\n";
          else if (next === "r") out += "\r";
          else if (next === "t") out += "\t";
          else if (next === "\"" || next === "\\") out += next;
          else out += `\\${next}`;
          i += 2;
          continue;
        }
        if (ch === "\"") {
          break;
        }
        out += ch;
        i += 1;
      }
      value = out;
    } else if (rawVal.startsWith("'")) {
      const closing = rawVal.indexOf("'", 1);
      value = closing === -1 ? rawVal.slice(1) : rawVal.slice(1, closing);
    } else if (rawVal.startsWith("#")) {
      value = "";
    } else {
      value = rawVal.replace(/\s+#.*$/, "").trim();
    }

    result[key] = value;
  }

  return result;
}

export function loadDotEnvFiles(cwd: string): Record<string, string> {
  const merged: Record<string, string> = {};
  for (const filename of [".env.local", ".env"]) {
    const filePath = resolve(cwd, filename);
    if (!existsSync(filePath)) continue;
    try {
      const parsed = parseDotEnv(readFileSync(filePath, "utf8"));
      for (const [key, value] of Object.entries(parsed)) {
        if (!(key in merged)) {
          merged[key] = value;
        }
      }
    } catch {
      // Ignore unreadable env files
    }
  }
  return merged;
}

function resolveEffectiveEnv(io: CliIo): Record<string, string | undefined> {
  const fromFiles = loadDotEnvFiles(io.cwd);
  const merged: Record<string, string | undefined> = { ...fromFiles };
  for (const [key, value] of Object.entries(io.env)) {
    if (value !== undefined) {
      merged[key] = value;
    }
  }
  return merged;
}

function loadConfigFile(cwd: string): { path: string; config: AndromedusConfigFile } | null {
  const filePath = resolve(cwd, "andromedus.json");
  if (!existsSync(filePath)) return null;
  try {
    const raw = readFileSync(filePath, "utf8");
    const parsed = JSON.parse(raw) as AndromedusConfigFile;
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    return { path: filePath, config: parsed };
  } catch {
    return null;
  }
}

function starterAuth(value: unknown): StarterAuth {
  if (value === "guest" || value === "managed" || value === "none") return value;
  throw new Error("Use guest, managed or none for the Andromedus auth setting.");
}

function configuredAuth(cwd: string) {
  const value = loadConfigFile(cwd)?.config.auth;
  if (typeof value === "object") { managedProviders(value); return "managed"; }
  return value === undefined ? undefined : starterAuth(value);
}

function writeConfigFile(cwd: string, patch: AndromedusConfigFile, onlyIfMissing: boolean): { path: string; written: boolean } {
  const targetPath = resolve(cwd, "andromedus.json");
  if (onlyIfMissing && existsSync(targetPath)) {
    return { path: targetPath, written: false };
  }
  let existing: Record<string, unknown> = {};
  if (existsSync(targetPath)) {
    try {
      const parsed = JSON.parse(readFileSync(targetPath, "utf8"));
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        existing = parsed as Record<string, unknown>;
      }
    } catch {
      existing = {};
    }
  }
  const next = { ...existing, ...patch };
  writeFileSync(targetPath, `${JSON.stringify(next, null, 2)}\n`, "utf8");
  return { path: targetPath, written: true };
}

function cloudSandboxPath(cwd: string): string {
  return resolve(cwd, ".andromedus", "cloud-sandbox.json");
}

function loadCachedCloudSandbox(cwd: string): CloudSandboxRecord | null {
  const path = cloudSandboxPath(cwd);
  if (!existsSync(path)) return null;
  try {
    const parsed = JSON.parse(readFileSync(path, "utf8")) as CloudSandboxRecord;
    if (!parsed || typeof parsed !== "object" || !parsed.claim?.token || !parsed.project?.slug || !parsed.credentials) {
      return null;
    }
    return parsed;
  } catch {
    return null;
  }
}

function saveCachedCloudSandbox(cwd: string, record: CloudSandboxRecord): string {
  ensureAndromedusGitignore(cwd);
  const path = cloudSandboxPath(cwd);
  writeFileSync(path, `${JSON.stringify(record, null, 2)}\n`, {mode: 0o600});
  chmodSync(path, 0o600);
  return path;
}

// ---------------------------------------------------------------------------
// Project env (.andromedus/env.json) & preview branch helpers
// ---------------------------------------------------------------------------

function previewsRootDir(cwd: string): string {
  return resolve(cwd, ".andromedus", "previews");
}

function previewDirPath(cwd: string, branchOrSlug: string): { slug: string; dir: string } {
  const slug = sanitizeProjectSlug(branchOrSlug);
  return { slug, dir: join(previewsRootDir(cwd), slug) };
}

function checkPreviewBranch(cwd: string, branch: string) {
  const { dir } = previewDirPath(cwd, branch);
  const meta = join(dir, "preview.json");
  if (!existsSync(meta) && (existsSync(join(dir, "env.json")) || existsSync(join(dir, "cloud.json")))) {
    throw new Error("Unidentified preview state. Move the existing preview directory aside and recreate it before deploying.");
  }
  if (existsSync(meta) && JSON.parse(readFileSync(meta, "utf8")).branch !== branch) {
    throw new Error("Preview name collision. Use the original branch name.");
  }
}

function envStorePath(cwd: string, previewBranch?: string, environment?:string): { path: string; previewSlug: string | null } {
  if (previewBranch) {
    const { slug, dir } = previewDirPath(cwd, previewBranch);
    return { path: join(dir, "env.json"), previewSlug: slug };
  }
  return { path: resolve(cwd, ".andromedus", environment ? "env."+environment+".json" : "env.json"), previewSlug: null };
}

function readOptionalEnv(filePath: string): Record<string, string> | undefined {
  let raw: string;
  try {
    raw = readFileSync(filePath, "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
    throw new Error("Unable to read function variables in " + filePath);
  }
  try {
    const parsed: unknown = JSON.parse(raw);
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed) &&
        Object.entries(parsed).every(([key, value]) => ENV_KEY_RE.test(key) && typeof value === "string")) {
      return Object.assign(Object.create(null), parsed);
    }
  } catch { /* Do not print parse errors with private contents. */ }
  throw new Error("Invalid function variables in " + filePath + ". Expected a JSON object of string values.");
}

function readJsonEnvStore(filePath: string): Record<string, string> {
  return readOptionalEnv(filePath) ?? Object.create(null);
}

// A stale build can contain values from a different deployment target.
// Only use these local stores for asset checks. Never merge them into the
// build environment or the selected backend's deployment payload.
function frontendSecretValues(cwd: string, branch?: string): string[] {
  const paths = new Set([undefined, "dev", "prod"].map(name => envStorePath(cwd, undefined, name).path));
  if (branch) paths.add(envStorePath(cwd, branch).path);
  const root = previewsRootDir(cwd);
  if (existsSync(root)) {
    for (const entry of readdirSync(root, { withFileTypes: true })) {
      if (entry.isDirectory()) paths.add(join(root, entry.name, "env.json"));
    }
  }
  return [...new Set([...paths].flatMap(path => Object.values(readJsonEnvStore(path))))];
}

function writeJsonEnvStore(cwd: string, filePath: string, vars: Record<string, string>): void {
  ensureAndromedusGitignore(cwd);
  mkdirSync(dirname(filePath), { recursive: true });
  const sorted: Record<string, string> = Object.create(null);
  for (const key of Object.keys(vars).sort()) {
    sorted[key] = vars[key]!;
  }
  writeFileSync(filePath, `${JSON.stringify(sorted, null, 2)}\n`, { mode: 0o600 });
  chmodSync(filePath, 0o600);
}

function loadProjectFunctionEnv(
  cwd: string,
  baseEnv: Record<string, string | undefined>,
  previewBranch?: string,
): Record<string, string | undefined> {
  const projectVars = readJsonEnvStore(resolve(cwd, ".andromedus", "env.json"));
  const previewVars = previewBranch
    ? readJsonEnvStore(envStorePath(cwd, previewBranch).path)
    : {};
  return {
    ...baseEnv,
    ...projectVars,
    ...previewVars,
  };
}

function loadOrCreatePreviewCredentials(
  cwd: string,
  previewSlug: string,
  projectOverride?: string,
): LocalDevCredentials {
  const { dir } = previewDirPath(cwd, previewSlug);
  const credPath = join(dir, "local.json");
  let existing: Partial<LocalDevCredentials> | null = null;
  if (existsSync(credPath)) {
    try {
      const parsed = JSON.parse(readFileSync(credPath, "utf8")) as Partial<LocalDevCredentials>;
      if (parsed && typeof parsed === "object") {
        existing = parsed;
      }
    } catch {
      existing = null;
    }
  }

  const baseProject =
    projectOverride ??
    loadConfigFile(cwd)?.config.project ??
    basename(resolve(cwd)) ??
    "local-app";
  const project = sanitizeProjectSlug(
    projectOverride ?? existing?.project ?? `${baseProject}-${previewSlug}`,
  );

  const credentials: LocalDevCredentials = {
    project,
    projectId: existing?.projectId ?? `local_${project}`,
    publishableKey: existing?.publishableKey ?? `and_pub_local_${randomBytes(16).toString("hex")}`,
    secretKey: existing?.secretKey ?? `and_sec_local_${randomBytes(24).toString("hex")}`,
    signingSecret: existing?.signingSecret ?? `and_jwt_local_${randomBytes(24).toString("hex")}`,
    createdAt: existing?.createdAt ?? new Date().toISOString(),
  };

  ensureAndromedusGitignore(cwd);
  mkdirSync(dir, { recursive: true });
  writeFileSync(credPath, `${JSON.stringify(credentials, null, 2)}\n`, "utf8");
  return credentials;
}

function loadPreviewCloudSandbox(cwd: string, previewBranch: string): CloudSandboxRecord | null {
  const { dir } = previewDirPath(cwd, previewBranch);
  const path = join(dir, "cloud.json");
  if (!existsSync(path)) return null;
  try {
    const parsed = JSON.parse(readFileSync(path, "utf8")) as CloudSandboxRecord;
    if (!parsed || typeof parsed !== "object" || !parsed.project?.slug || !parsed.credentials) {
      return null;
    }
    return parsed;
  } catch {
    return null;
  }
}

function detectGitBranch(cwd: string): string | null {
  let current = resolve(cwd);
  for (let depth = 0; depth < 8; depth += 1) {
    const gitEntry = join(current, ".git");
    if (existsSync(gitEntry)) {
      let gitDir = gitEntry;
      try {
        const content = readFileSync(gitEntry, "utf8").trim();
        const match = /^gitdir:\s*(.+)$/i.exec(content);
        if (match?.[1]) {
          gitDir = isAbsolute(match[1]) ? match[1] : resolve(current, match[1]);
        }
      } catch {
        // `.git` is a directory, not a file
      }
      const headPath = join(gitDir, "HEAD");
      if (existsSync(headPath)) {
        try {
          const head = readFileSync(headPath, "utf8").trim();
          const refMatch = /^ref:\s*refs\/heads\/(.+)$/.exec(head);
          if (refMatch?.[1]) return refMatch[1].trim();
        } catch {
          return null;
        }
      }
      return null;
    }
    const parent = dirname(current);
    if (parent === current) break;
    current = parent;
  }
  return null;
}

function ensurePreviewMetadata(
  cwd: string,
  branch: string,
  cloudRecord?: CloudSandboxRecord | null,
): PreviewRecord {
  checkPreviewBranch(cwd, branch);
  const { slug, dir } = previewDirPath(cwd, branch);
  ensureAndromedusGitignore(cwd);
  mkdirSync(dir, { recursive: true });

  const metaPath = join(dir, "preview.json");
  if (!existsSync(metaPath)) {
    // Reserve this normalized name before writing any credentials or variables.
    writeFileSync(metaPath, JSON.stringify({ branch }), { flag: "wx", mode: 0o600 });
  }
  const existing = JSON.parse(readFileSync(metaPath, "utf8")) as Partial<PreviewRecord>;
  if (existing.branch !== branch) throw new Error("Preview name collision.");

  const dbPath = join(dir, "dev.db");
  const envPath = join(dir, "env.json");

  const existingCloud = cloudRecord ?? loadPreviewCloudSandbox(cwd, slug);
  if (cloudRecord) {
    writeFileSync(join(dir, "cloud.json"), `${JSON.stringify(cloudRecord, null, 2)}\n`, { mode: 0o600 });
  }

  const record: PreviewRecord = {
    branch: existing?.branch ?? branch,
    slug,
    createdAt: existing?.createdAt ?? new Date().toISOString(),
    dbPath,
    envPath,
    cloud: Boolean(existingCloud),
  };
  writeFileSync(metaPath, `${JSON.stringify(record, null, 2)}\n`, "utf8");

  return {
    ...record,
    ...(existingCloud ? { cloudSandbox: existingCloud } : {}),
  };
}

// ---------------------------------------------------------------------------
// Schema, manifest & function loading helpers
// ---------------------------------------------------------------------------

function buildManifestFromLoaded(functionsDir: string, loaded: StageAndLoadResult): BackendManifest {
  const queries: BackendFunctionManifestEntry[] = [];
  const mutations: BackendFunctionManifestEntry[] = [];
  const actions: BackendFunctionManifestEntry[] = [];

  for (const path of [...loaded.functions.keys()].sort()) {
    const fn = loaded.functions.get(path)!;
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

  const httpRoutes: BackendHttpRouteManifestEntry[] = (loaded.httpRouter?.routes ?? []).map((r) => ({
    method: r.method,
    ...(r.path !== undefined ? { path: r.path } : {}),
    ...(r.pathPrefix !== undefined ? { pathPrefix: r.pathPrefix } : {}),
  }));

  const crons: BackendCronManifestEntry[] = (loaded.cronRegistry?.list() ?? []).map((c) => ({
    name: c.name,
    schedule: c.schedule,
    functionPath: c.functionPath,
    args: c.args,
  }));

  const queues: BackendQueueManifestEntry[] = [...loaded.queues.values()]
    .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
    .map((q) => ({
      name: q.name,
      path: q.path,
      ...(q.def.maxRetries !== undefined ? { maxRetries: q.def.maxRetries } : {}),
      ...(q.def.maxBatchSize !== undefined ? { maxBatchSize: q.def.maxBatchSize } : {}),
      ...(q.def.backoff !== undefined ? { backoff: q.def.backoff } : {}),
      ...(q.def.deadLetterQueue !== undefined ? { deadLetterQueue: q.def.deadLetterQueue } : {}),
    }));

  const workflows: BackendWorkflowManifestEntry[] = [...loaded.workflows.values()]
    .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
    .map((w) => ({
      name: w.name,
      path: w.path,
      argsSchema: w.def.argsSchemaJson,
      ...(w.def.returnsSchemaJson !== undefined ? { returnsSchema: w.def.returnsSchemaJson } : {}),
    }));

  const tables = loaded.schema ? Object.keys(loaded.schema.tables).sort() : [];
  const version = "v" + randomBytes(16).toString("hex");

  return {
    version,
    reloadedAt: Date.now(),
    functionsDir,
    hasSchema: loaded.schema !== null,
    tables,
    queries,
    mutations,
    actions,
    httpRoutes,
    crons,
    queues,
    workflows,
    errors: loaded.errors,
  };
}

async function loadLocalBackendSnapshot(
  cwd: string,
  configuredDir?: string,
): Promise<{ functionsDir: string; loaded: StageAndLoadResult; manifest: BackendManifest }> {
  const functionsDir = resolveFunctionsDir(cwd, configuredDir);
  if (!functionsDir) {
    throw new Error(
      "No Andromedus functions directory found. Pass --dir <dir> or run `andromedus init --backend`.",
    );
  }
  const revision = Date.now() + Math.floor(Math.random() * 1000);
  const loaded = await stageAndLoadFunctions({ cwd, functionsDir, revision });
  try {
    const manifest = buildManifestFromLoaded(functionsDir, loaded);
    return { functionsDir, loaded, manifest };
  } finally {
    try {
      rmSync(loaded.revDir, { recursive: true, force: true });
    } catch {
      // Best-effort cleanup of temp staged revision dir
    }
  }
}

function normalizeSchemaSnapshot(
  raw: SchemaSnapshot | RuntimeSchemaSnapshot | null | undefined,
): SchemaSnapshot | null {
  if (!raw || typeof raw !== "object" || !raw.tables) return null;
  if (Array.isArray(raw.tables)) {
    const tables: Record<string, TableSnapshot> = {};
    for (const t of raw.tables) {
      if (t && typeof t === "object" && typeof t.name === "string") {
        tables[t.name] = t;
      }
    }
    return { version: 1, tables };
  }
  return {
    version: 1,
    tables: raw.tables as Record<string, TableSnapshot>,
  };
}

function parseExpectedVersionFlag(flags: Record<string, string | boolean>): number | undefined {
  const raw = flagString(flags, "expected-version");
  if (raw === undefined) {
    if (flags["expected-version"] === true) {
      throw new Error("Missing value for --expected-version. Expected a non-negative integer.");
    }
    return undefined;
  }
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < 0) {
    throw new Error(
      `Invalid --expected-version value ${JSON.stringify(raw)}. Expected a non-negative integer.`,
    );
  }
  return parsed;
}

function parsePositiveIntFlag(
  flags: Record<string, string | boolean>,
  key: string,
): number | undefined {
  const raw = flagString(flags, key);
  if (raw === undefined) {
    if (flags[key] === true) {
      throw new Error(`Missing value for --${key}. Expected a positive integer.`);
    }
    return undefined;
  }
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed <= 0) {
    throw new Error(
      `Invalid --${key} value ${JSON.stringify(raw)}. Expected a positive integer.`,
    );
  }
  return parsed;
}

function inferContentType(filePath: string): string {
  switch (extname(filePath).toLowerCase()) {
    case ".json":
      return "application/json";
    case ".txt":
    case ".log":
      return "text/plain; charset=utf-8";
    case ".md":
      return "text/markdown; charset=utf-8";
    case ".html":
    case ".htm":
      return "text/html; charset=utf-8";
    case ".css":
      return "text/css; charset=utf-8";
    case ".js":
    case ".mjs":
      return "application/javascript; charset=utf-8";
    case ".ts":
      return "text/typescript; charset=utf-8";
    case ".csv":
      return "text/csv; charset=utf-8";
    case ".png":
      return "image/png";
    case ".jpg":
    case ".jpeg":
      return "image/jpeg";
    case ".gif":
      return "image/gif";
    case ".webp":
      return "image/webp";
    case ".svg":
      return "image/svg+xml";
    case ".pdf":
      return "application/pdf";
    case ".mp4":
      return "video/mp4";
    case ".mp3":
      return "audio/mpeg";
    case ".zip":
      return "application/zip";
    default:
      return "application/octet-stream";
  }
}

async function applySchemaCompatible(
  server: AndromedusServer,
  schema: SchemaDefinition<any>,
  secretKey: string,
  fetchImpl?: FetchLike,
  applyOpts?: ApplySchemaOptions,
): Promise<ApplySchemaResult> {
  try {
    return await server.schema.apply(schema, applyOpts);
  } catch (err) {
    // Local dev-server expects `tables` as Record<string, TableSnapshot>, whereas
    // cloud edge runtime expects `tables` as TableSnapshot[] (sent by server.schema.apply).
    if (
      err instanceof AndromedusError &&
      err.code === "invalid" &&
      /tables.*object/i.test(err.message)
    ) {
      const fetchFn = fetchImpl ?? globalThis.fetch;
      if (!fetchFn) throw err;
      const body: Record<string, unknown> = { snapshot: schema.toSnapshot() };
      if (applyOpts?.expectedVersion !== undefined) body.expectedVersion = applyOpts.expectedVersion;
      if (applyOpts?.allowBreaking !== undefined) body.allowBreaking = applyOpts.allowBreaking;
      const res = await fetchFn(`${server.baseUrl}/schema/apply`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${secretKey}`,
        },
        body: JSON.stringify(body),
      });
      const parsed = await safeParseJsonResponse<Record<string, unknown>>(res);
      if (!res.ok) {
        const detail =
          (typeof parsed?.message === "string" && parsed.message) ||
          (typeof parsed?.error === "string" && parsed.error) ||
          `HTTP ${res.status}`;
        throw new AndromedusError(res.status === 409 ? "conflict" : "invalid", detail, {
          status: res.status,
        });
      }
      return (parsed ?? {
        version: 1,
        appliedStatements: [],
        warnings: [],
        destructiveChanges: [],
        tables: [],
      }) as unknown as ApplySchemaResult;
    }
    throw err;
  }
}

function formatDestructiveItem(item: unknown): string {
  if (typeof item === "string") return item;
  if (item && typeof item === "object" && typeof (item as { detail?: unknown }).detail === "string") {
    return (item as { detail: string }).detail;
  }
  return JSON.stringify(item);
}

function manifestCounts(manifest: Record<string, unknown>) {
  const arrLen = (key: string): number => (Array.isArray(manifest[key]) ? (manifest[key] as unknown[]).length : 0);
  return {
    tables: arrLen("tables"),
    queries: arrLen("queries"),
    mutations: arrLen("mutations"),
    actions: arrLen("actions"),
    httpRoutes: arrLen("httpRoutes"),
    crons: arrLen("crons"),
    queues: arrLen("queues"),
    workflows: arrLen("workflows"),
    errors: arrLen("errors"),
  };
}

function formatManifestSummaryLines(manifest: BackendManifest, watching?: boolean): string[] {
  const lines: string[] = [
    `  Functions dir:   ${manifest.functionsDir}`,
    `  Schema tables:   ${manifest.tables.length > 0 ? manifest.tables.join(", ") : "(none)"}`,
    `  Functions:       ${manifest.queries.length} queries, ${manifest.mutations.length} mutations, ${manifest.actions.length} actions`,
    `  HTTP / Crons:    ${manifest.httpRoutes.length} http routes, ${manifest.crons.length} crons, ${manifest.queues.length} queues, ${manifest.workflows.length} workflows`,
  ];
  if (watching !== undefined) {
    lines.push(`  Watcher:         ${watching ? "active" : "disabled"}`);
  }
  if (manifest.errors.length > 0) {
    lines.push(`  Load errors:     ${manifest.errors.length}`);
    for (const err of manifest.errors) {
      lines.push(`    - ${err.file}: ${err.message}`);
    }
  }
  return lines;
}

function isTimestampExpired(iso: string | null | undefined): boolean {
  if (!iso) return false;
  const ts = Date.parse(iso);
  if (!Number.isFinite(ts)) return false;
  return ts <= Date.now();
}

function resolveControlUrl(flags: Record<string, string | boolean>, io: CliIo, fallback?: string): string {
  return (
    flagString(flags, "control-url") ??
    envString(io.env, "ANDROMEDUS_CONTROL_URL") ??
    fallback ??
    DEFAULT_CONTROL_URL
  ).replace(/\/+$/, "");
}

function resolveRuntimeConfig(flags: Record<string, string | boolean>, io: CliIo) {
  const file = loadConfigFile(io.cwd);
  const url = (
    flagString(flags, "url") ??
    envString(io.env, "ANDROMEDUS_URL") ??
    envString(io.env, "DURANGO_LIVE_URL") ??
    file?.config.url ??
    DEFAULT_EDGE_URL
  ).replace(/\/+$/, "");

  const project =
    flagString(flags, "project") ??
    envString(io.env, "ANDROMEDUS_PROJECT") ??
    envString(io.env, "DURANGO_LIVE_PROJECT") ??
    file?.config.project;

  const secretKey =
    flagString(flags, "secret-key") ??
    envString(io.env, "ANDROMEDUS_SECRET_KEY") ??
    envString(io.env, "DURANGO_LIVE_SECRET_KEY");

  const publishableKey =
    flagString(flags, "publishable-key") ??
    envString(io.env, "ANDROMEDUS_PUBLISHABLE_KEY") ??
    envString(io.env, "DURANGO_LIVE_PUBLISHABLE_KEY");

  const jwtSecret =
    flagString(flags, "secret") ??
    envString(io.env, "ANDROMEDUS_JWT_SECRET") ??
    envString(io.env, "DURANGO_LIVE_JWT_SECRET");

  const functionsDir =
    flagString(flags, "dir") ??
    file?.config.functionsDir;

  return {
    url,
    project,
    secretKey,
    publishableKey,
    jwtSecret,
    functionsDir,
    configPath: file?.path ?? null,
  };
}

function parseJsonArg(raw: string, label: string): unknown {
  try {
    return JSON.parse(raw);
  } catch {
    throw new Error(`Invalid JSON for ${label}.`);
  }
}

async function safeParseJsonResponse<T>(res: Response): Promise<T | null> {
  const text = await res.text();
  if (!text.trim()) return null;
  try {
    return JSON.parse(text) as T;
  } catch {
    return null;
  }
}

function printHelp(stdout: (line: string) => void): void {
  stdout(
    [
      `andromedus v${CLI_VERSION} — Realtime edge backend CLI (Powered by Durango)`,
      "",
      "Usage:",
      "  andromedus <command> [options]",
      "",
      "Zero-account quickstart:",
      "  init --detect [--json]                               Inspect this package without writing files",
      "  add auth|database|realtime|storage [--dry-run]         Generate one integration in an existing project",
      "  inspect storage [--json]                              Plan a save migration from source without running the project",
      "  inspect | explain <module:function> [--json]           Inspect the backend or Metaloot game in a trusted project",
      "  doctor --local [--fix]                               Diagnose local modules and optionally regenerate types",
      "  test | verify | production-check [--json]              Run tests or local release checks in a trusted project",
      "  verify | production-check [--baseline <file>]          Compare with a previous schema snapshot",
      "  handoff [--json]                                     Print restart, safety and ownership steps",
      "  studio [--port <n>]                                  Open read-only Studio for a local server",
      "  logs --follow | trace --last-failure                  Watch calls or inspect the last failed trace",
      "  init [--backend] [--dir <dir>] [--project <slug>]      Initialize andromedus.json (and starter backend)",
      "       [--url <url>] [--force]",
      "  dev [--port <n>] [--host <host>] [--project <slug>]    Start local dev server with functions & hot reload",
      "      [--dir <dir>] [--once] [--no-watch] [--preview <branch>]",
      "      [--db <path>] [--env-file <path>] [--no-env] [--reset] [--strict-port]",
      "  dev --cloud [--new] [--name <name>] [--region <hint>] [--env-file <path>] Provision a free temporary cloud sandbox + claim URL",
      "      [--control-url <url>] [--no-env]",
      "  claim [token] [--preview <branch>] [--control-url <url>] Inspect status and display a private claim link",
      "",
      "Backend-as-code (Phase 2):",
      "  codegen [--dir <dir>] [--check]                        Generate typed _generated/{api,dataModel,server}.ts",
      "  fn list [--dir <dir>]                                  List deployed or local queries, mutations, actions & routes",
      "  fn run <path> [json-args] [--kind query|mutation|action|compute]",
      "                                                         Invoke a backend function directly",
      "  schema diff [--dir <dir>] [--dialect sqlite|postgres]  Diff local schema.ts against target database",
      "  schema check [--dir <dir>]                             Validate forward schema compatibility (exits 1 if breaking)",
      "  schema push [--dir <dir>] [--expected-version <n>] [--allow-breaking]",
      "                                                         Apply local schema.ts migrations to target server",
      "  schema status                                          Show applied schema version & table row counts",
      "  schema history [--limit <n>]                           Show schema revision history",
      "  logs [--limit <n>] [--kind <kind>] [--path <fn>] [--errors]",
      "                                                         Inspect recent function execution logs",
      "  env list [--preview <branch>] [--reveal]               List project or preview environment variables",
      "  env set <KEY> --from-env <NAME>                        Read a value without putting it in argv",
      "  doctor [--preview <branch> | --environment dev|prod]    Check release pairing, schema and recent failures",
      "  release inspect | release rollback --confirm <id> [--app]   Inspect backend or revert a compatible release",
      "  env get <KEY> [--preview <branch>]                     Read a project or preview environment variable",
      "  env set <KEY> <VALUE> | <KEY=VALUE> [--preview <branch>]",
      "                                                         Set a project or preview environment variable",
      "  env unset <KEY> [--preview <branch>]                   Remove a project or preview environment variable",
      "  export [--out <file>] [--preview <branch>]             Export tables, schema & KV snapshot as JSON",
      "  introspect | connect postgres [--env DATABASE_URL]    Generate typed validators and reviewable outbox SQL",
      "  mcp [--allow-local [--allow-local-calls]] [--allow-build] [--allow-diagnostics] [--allow-production]   Serve project tools over stdio",
      "",
      "Managed hosting (trusted apps only)",
      "  launch --plan | launch [--device] [--auth google|durango] [--name <app>] [--region <hint>]  Check config or launch with Code or browser approval",
      "  launch --approval-only | launch --status               Authorize a new project or check status without publishing",
      "  login [--device] | whoami | logout [--private|--production]   Manage OS credentials",
      "  link <project-slug> [--device]                         Authorize an existing production project",
      "  preview --private [--ttl-hours 1..168] [--region <hint>] [--device]      Protect backend access. Static files are public.",
      "  deploy [--production|--private]                        Deploy with a linked grant or ANDROMEDUS_DEPLOY_TOKEN",
      "  inspect | verify | doctor --production|--private        Inspect or verify a hosted application",
      "  diagnostics --production|--private                     Recent execution summaries, forecast and budget warnings",
      "  verify --production|--private --deep [--device]        Test an isolated replica with owner approval",
      "  recovery status|checkpoint|disable|schedule [--hours <n>] [--hub <hub>] [--confirm <project>]   Manage checkpoints",
      "  recovery plan|branch (--at <ISO> | --point <seq>) [--name <name>] [--confirm <project>] [--hub <hub>]   Plan or restore locally",
      "  recovery archive --point <seq> --name <name> --confirm <project> [--hub <hub>]   Write encrypted local archive",
      "  recovery restore --archive <file> --name <name> --confirm <project>   Restore archive to a new local database",
      "  costs | releases | rollback --confirm <backend-release> [--private]   Inspect limits or revert a paired release",
      "  migrate --from <export> --tables <names> [--dry-run]    Plan an offline, owner-reviewed data import",
      "  trace <id> [--linked] [--preview <branch>]              Inspect a call and related jobs",
      "  create <name> [--start] [--template <name>]            Scaffold a React app, optionally install and run locally",
      "    [--access private|organization|admin|public]          Private by default. Use public for a shared demo.",
      "    [--auth guest|managed|none]                         Explicit guest/none selects public access by default.",
      "  templates                                             List local examples and access defaults",
      "  start [--port <backend>] [--frontend-port <n>] [--json]  Run the installed starter locally without an account",
      "  preview [--public] [--branch <name>] [--no-dashboard] [--name <app>] [--region <hint>] [--out <dir>] [--seed <mutation>] [--from <branch>] Publish a public link for 72 hours",
      "  dev --share [--branch <name>]                         Rebuild and refresh a hosted preview on file changes",
      "  preview attach [branch]                               Add an existing link to the signed-in dashboard",
      "  preview status|rollback [branch]                      Inspect or roll back the frontend release",
      "  deploy --app [--claimed <branch>] [--out <dir>]         Publish an app. Set ANDROMEDUS_CLAIMED_KEY in the shell after claiming.",
      "  preview create [branch] [--cloud] [--region <hint>] [--control-url <url>] Create an isolated local or cloud preview branch",
      "  preview list                                           List preview environments",
      "  preview delete --private [--json]                     Permanently remove this linked private preview and its data",
      "  preview delete <branch> [--local-only]                Remove a preview and its remote sandbox",
      "  deploy [--dir <dir>] [--preview <branch>] [--dry-run] [--expected-version <n>] [--allow-breaking]",
      "                                                         Validate, codegen, and deploy schema & manifest",
      "",
      "Postgres CDC & fine-grained reactivity (Phase 3):",
      "  cdc sql [--outbox|--wal|--full] [--dir <dir>] [--tables <t1,t2>]",
      "          [--schema <pgSchema>] [--publication <name>] [--out <file>]",
      "                                                         Generate Postgres outbox, WAL publication, or full setup SQL",
      "  cdc status [--shard <key>]                             Inspect CDC cursors & fine-grained reactivity stats",
      "",
      "Postgres hosted anywhere (your database or an Andromedus-managed one):",
      "  postgres scaffold --table <table> --tenant-column <col> [--prefix team] [--suffix notes] [--schema public] [--dir <new-dir>]",
      "  postgres setup [--tables <t1,t2>] [--schema <pgSchema>] [--id-column <col>] [--out <file>] [--apply] [--env DATABASE_URL]",
      "                                                         Print or apply idempotent outbox SQL (safe to rerun)",
      "  postgres relay [--routes <file>] [--interval <ms>] [--batch-size <n>] [--no-ingest] [--env DATABASE_URL]",
      "                                                         Deliver committed outbox changes to your topics (long-running)",
      "",
      "Snapshots & file storage (Phase 4):",
      "  snapshot create [label]                                Create a point-in-time database snapshot",
      "  snapshot list [--limit <n>]                            List available database snapshots",
      "  snapshot restore <snapshotId>                          Restore database state from a snapshot",
      "  storage list [--limit <n>] [--prefix <p>]              List stored files and metadata",
      "  storage upload <filePath> [--content-type <ct>] [--access signed|public|private]",
      "                                                         Upload a file (automatic multipart above 48 MiB)",
      "  storage url <storageId> [--expires <seconds>]          Generate a download URL for a stored file",
      "  storage delete <storageId>                             Delete a file from Andromedus Storage",
      "",
      "Runtime primitives & ops:",
      "  status                                                 Show resolved project & environment config",
      "  health [--url <url>]                                   Ping the Andromedus edge runtime (/healthz)",
      "  console                                                Print the Andromedus web console URL",
      "  token mint --user <id> [--secret <key>]                Mint a signed HS256 client JWT",
      "             [--email <email>] [--name <name>] [--ttl <seconds>]",
      "  publish <topic> --event <name> [--payload <json>]      Push a direct realtime delta to subscribers",
      "          [--shard <key>]",
      "  state get <key> [--shard <key>]                        Read a hot DO-SQLite state key",
      "  state set <key> <json> [--ttl-ms <ms>] [--shard <key>] Write a hot state value",
      "  state incr <key> [delta] [--by <n>] [--shard <key>]    Atomically increment a hot state counter",
      "  state delete <key> [--shard <key>]                     Delete a hot state key",
      "  queues send <queue> --payload <json> [--delay <sec>] [--shard <key>]",
      "  queues dlq <queue> [--shard <key>]                     Inspect dead-letter queue entries",
      "",
      "Global options:",
      "  --url <url>             Edge base URL (default: https://api.andromedus.dev)",
      "  --project <slug>        Project slug (or ANDROMEDUS_PROJECT / andromedus.json)",
      "  --secret-key <key>      Server API key (or ANDROMEDUS_SECRET_KEY)",
      "  --json                  Print raw JSON output where applicable",
      "  -v, --version           Print version",
      "  -h, --help              Show this help",
      "",
      `Console & API keys: ${CONSOLE_URL}`,
    ].join("\n"),
  );
}

function requireServerClient(flags: Record<string, string | boolean>, io: CliIo, timeoutMs?: number) {
  const cfg = resolveRuntimeConfig(flags, io);
  if (!cfg.project) {
    throw new Error(
      "Missing project slug. Pass --project <slug>, set ANDROMEDUS_PROJECT, or run `andromedus init --project <slug>`.",
    );
  }
  if (!cfg.secretKey) {
    throw new Error(
      `Missing server API key. Pass --secret-key <key> or set ANDROMEDUS_SECRET_KEY (get one at ${CONSOLE_URL}).`,
    );
  }
  return createLiveServer({
    url: cfg.url,
    project: cfg.project,
    secretKey: cfg.secretKey,
    fetch: io.fetch,
    timeoutMs,
  });
}

async function waitForShutdown(signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return;
  await new Promise<void>((resolveWait) => {
    let settled = false;
    const finish = () => {
      if (settled) return;
      settled = true;
      process.off("SIGINT", finish);
      process.off("SIGTERM", finish);
      signal?.removeEventListener("abort", finish);
      resolveWait();
    };
    process.once("SIGINT", finish);
    process.once("SIGTERM", finish);
    signal?.addEventListener("abort", finish, { once: true });
  });
}

// ---------------------------------------------------------------------------
// Command handlers
// ---------------------------------------------------------------------------

async function runLocalDevCommand(flags: Record<string, string | boolean>, io: CliIo, asJson: boolean, app = false): Promise<number> {
  const portRaw = restartPort ?? flagString(flags, "port");
  let port: number | undefined;
  if (portRaw !== undefined) {
    port = Number(portRaw);
    if (!Number.isInteger(port) || port < 0 || port > 65535) {
      throw new Error(`Invalid --port value ${JSON.stringify(portRaw)}. Expected an integer between 0 and 65535.`);
    }
  }

  const host = flagString(flags, "host");
  const project = flagString(flags, "project");
  const explicitDbPath = flagString(flags, "db");
  const envFile = flagString(flags, "env-file");
  const noEnv = flags["no-env"] === true;
  const reset = flags.reset === true && !restartPort;
  const strictPort = flags["strict-port"] === true;
  const once = flags.once === true;
  const noWatch = flags["no-watch"] === true;
  const previewBranch = flagString(flags, "preview");
  const explicitDir = flagString(flags, "dir");
  const configFunctionsDir = loadConfigFile(io.cwd)?.config.functionsDir;
  const functionsDirOpt = explicitDir ?? configFunctionsDir;

  if (explicitDir) {
    const resolvedExplicit = resolveFunctionsDir(io.cwd, explicitDir);
    if (!resolvedExplicit) {
      throw new Error(`Functions directory not found: ${resolve(io.cwd, explicitDir)}`);
    }
  }

  let dbPath = explicitDbPath;
  let previewSlug: string | null = null;
  let previewCredentials: LocalDevCredentials | undefined;
  let persistCredentials: boolean | undefined;

  if (previewBranch) {
    const meta = ensurePreviewMetadata(io.cwd, previewBranch);
    previewSlug = meta.slug;
    if (!dbPath) {
      dbPath = meta.dbPath;
    }
    previewCredentials = loadOrCreatePreviewCredentials(io.cwd, meta.slug, project);
    persistCredentials = false;
  }

  const functionEnv = loadProjectFunctionEnv(io.cwd, io.env, previewBranch);
  const watchFunctions = !once && !noWatch;

  const onFunctionsReload = (info: BackendReloadInfo) => {
    countBuild();
    if (asJson) return;
    const filesLabel = info.changedFiles.length > 0 ? info.changedFiles.join(", ") : "functions";
    const summary = `${info.manifest.queries.length}q/${info.manifest.mutations.length}m/${info.manifest.actions.length}a`;
    io.stdout(`[andromedus] Reloaded ${filesLabel} (${info.manifest.version}) · ${summary}`);
    for (const err of info.manifest.errors) {
      io.stderr(`[andromedus] Reload error in ${err.file}: ${err.message}`);
    }
  };

  const devServer = await startLocalDevServer({
    cwd: io.cwd,
    port: once ? (port ?? 0) : port,
    host,
    project: previewCredentials?.project ?? project,
    dbPath,
    reset,
    strictPort,
    persistCredentials,
    credentials: previewCredentials,
    tickIntervalMs: once ? 0 : undefined,
    fetch: io.fetch,
    functionsDir: functionsDirOpt,
    watchFunctions,
    onFunctionsReload,
    functionEnv,
  });

  try {
    if (recycle) restartPort = String(devServer.port);
    const manifest = devServer.backend ? devServer.backend.getManifest() : null;
    const loadErrors = manifest?.errors ?? [];
    const hasErrors = loadErrors.length > 0;

    if (app && (!manifest || hasErrors)) {
      throw new Error("Backend functions failed to load. Run andromedus dev --once for diagnostics.");
    }
    let envResult: WriteAndromedusEnvFileResult | null = null;
    if (!noEnv && (!once || envFile !== undefined)) {
      envResult = writeAndromedusEnvFile({
        cwd: io.cwd,
        envFile,
        url: devServer.url,
        project: devServer.project,
        publishableKey: devServer.credentials.publishableKey,
        secretKey: devServer.credentials.secretKey,
        signingSecret: devServer.credentials.signingSecret,
        mode: "local",
        protectExisting: app,
      });
    }

    const configResult = once
      ? { path: resolve(io.cwd, "andromedus.json"), written: false }
      : writeConfigFile(
          io.cwd,
          {
            url: devServer.url,
            project: devServer.project,
            ...(explicitDir && explicitDir !== DEFAULT_FUNCTIONS_DIR ? { functionsDir: explicitDir } : {}),
          },
          true,
        );

    if (app) {
      const { serveFrontend } = await import("./local-app.js");
      const frontend = await serveFrontend(io.cwd, devServer,
        flags["frontend-port"] === undefined ? undefined : Number(flags["frontend-port"]));
      try {
        const status = frontend.status;
        io.stdout(asJson ? JSON.stringify(status) :
          "Ready locally. No account required.\nOpen " + status.frontend +
          "\nBackend " + status.backend + " (" + status.database + ")\nPress Ctrl+C to stop both servers.");
        await waitForShutdown(io.signal);
        return 0;
      } finally {
        await frontend.close();
      }
    }

    if (asJson) {
      io.stdout(
        JSON.stringify({
          ok: !hasErrors,
          mode: "local",
          once,
          preview: previewSlug,
          url: devServer.url,
          wsUrl: devServer.wsUrl,
          host: devServer.host,
          port: devServer.port,
          project: devServer.project,
          credentials: {
            publishableKey: devServer.credentials.publishableKey,
            secretKey: devServer.credentials.secretKey,
            signingSecret: devServer.credentials.signingSecret,
          },
          dbPath: devServer.dbPath,
          storageBackend: devServer.storageBackend,
          envFile: envResult?.path ?? null,
          frameworks: envResult?.frameworks ?? [],
          configFile: configResult.path,
          configCreated: configResult.written,
          backend: manifest
            ? {
                functionsDir: manifest.functionsDir,
                version: manifest.version,
                watching: watchFunctions,
                tables: manifest.tables,
                counts: manifestCounts(manifest as unknown as Record<string, unknown>),
                errors: manifest.errors,
                manifest,
              }
            : null,
        }),
      );
    } else {
      const header = once
        ? "Andromedus one-shot sync complete"
        : previewSlug
          ? `Andromedus local dev server running (preview: ${previewSlug})`
          : "Andromedus local dev server running (no account required)";
      const lines = [
        header,
        "",
        `  HTTP URL:        ${devServer.url}`,
        `  WebSocket URL:   ${devServer.wsUrl}`,
        `  Project:         ${devServer.project}`,
        `  Storage:         ${devServer.dbPath} (${devServer.storageBackend})`,
      ];
      if (previewSlug) {
        lines.push(`  Preview branch:  ${previewSlug}`);
      }
      if (manifest) {
        lines.push("", ...formatManifestSummaryLines(manifest, watchFunctions));
      }
      if (!once) {
        lines.push(
          "",
          `  Publishable key: ${devServer.credentials.publishableKey}`,
          `  Secret key:      ${devServer.credentials.secretKey}`,
          `  JWT secret:      ${devServer.credentials.signingSecret}`,
        );
      }
      if (envResult) {
        const fwSuffix = envResult.frameworks.length > 0 ? ` (${envResult.frameworks.join(", ")})` : "";
        lines.push("", `  Updated env:     ${envResult.path}${fwSuffix}`);
      }
      if (configResult.written) {
        lines.push(`  Created config:  ${configResult.path}`);
      }
      if (!once) {
        lines.push("", "Ready. Press Ctrl+C to stop.");
      }
      io.stdout(lines.join("\n"));
      if (hasErrors) {
        for (const err of loadErrors) {
          io.stderr(`Error: ${err.file}: ${err.message}`);
        }
      }
    }

    if (once) {
      return hasErrors ? 1 : 0;
    }

    await waitForShutdown(io.signal);
    return 0;
  } finally {
    await devServer.close();
  }
}

async function runCloudDevCommand(flags: Record<string, string | boolean>, io: CliIo, asJson: boolean): Promise<number> {
  const fetchFn = io.fetch ?? globalThis.fetch;
  if (!fetchFn) {
    throw new Error("No `fetch` implementation available in this runtime.");
  }

  const controlUrl = resolveControlUrl(flags, io);
  const forceNew = flags.new === true;
  const customName = flagString(flags, "name");
  const locationHint = parseLocationHint(flags.region);
  const envFile = flagString(flags, "env-file");
  const noEnv = flags["no-env"] === true;

  let record: CloudSandboxRecord | null = null;
  let reused = false;

  if (!forceNew) {
    const cached = loadCachedCloudSandbox(io.cwd);
    if (
      cached &&
      cached.controlUrl.replace(/\/+$/, "") === controlUrl &&
      (cached.status === "claimed" || !isTimestampExpired(cached.claim.expiresAt ?? cached.project.expiresAt))
    ) {
      let alreadyClaimed = cached.status === "claimed";
      try {
        const checkRes = await fetchFn(`${controlUrl}/api/live/claim/${encodeURIComponent(cached.claim.token)}`, {
          method: "GET", redirect: "error", signal: AbortSignal.timeout(15000),
          headers: { Accept: "application/json" },
        });
        if (checkRes.ok) {
          const checkBody = await safeParseJsonResponse<ClaimStatusResponse>(checkRes);
          const status = checkBody?.status;
          if (status === "claimed") alreadyClaimed = true;
          if (status === "claimable" && !alreadyClaimed) {
            record = {
              ...cached,
              status,
              project: {
                ...cached.project,
                ...(checkBody?.project?.expiresAt !== undefined ? { expiresAt: checkBody.project.expiresAt } : {}),
                ...(checkBody?.claimedAt !== undefined ? { claimedAt: checkBody.claimedAt } : {}),
              },
              claim: {
                ...cached.claim,
                ...(checkBody?.claim?.url ? { url: checkBody.claim.url } : checkBody?.claimUrl ? { url: checkBody.claimUrl } : {}),
                ...(checkBody?.expiresAt !== undefined ? { expiresAt: checkBody.expiresAt } : {}),
              },
            };
            reused = true;
            saveCachedCloudSandbox(io.cwd, record);
          }
        }
      } catch {
        // Network/check failure -> fall through to provision a fresh sandbox
      }
      if (alreadyClaimed) {
        throw new Error("Sandbox already claimed. Create a new server key in the console for this project or use dev --cloud --new for a separate sandbox.");
      }
    }
  }

  if (!record) {
    const sandboxName = customName ?? (basename(resolve(io.cwd)) || "andromedus-sandbox");
    const auth = configuredAuth(io.cwd);
    record = await provisionCloudSandbox(
      controlUrl,
      sandboxName,
      fetchFn,
      auth,
      auth === "guest" || auth === "managed" ? "http://localhost:5173" : undefined,
      undefined,
      undefined,
      locationHint,
    );
    saveCachedCloudSandbox(io.cwd, record);
  }

  const edgeUrl = (record.project.edgeUrl || record.project.endpointUrl || DEFAULT_EDGE_URL).replace(/\/+$/, "");

  let envResult: WriteAndromedusEnvFileResult | null = null;
  if (!noEnv) {
    envResult = writeAndromedusEnvFile({
      cwd: io.cwd,
      envFile,
      url: edgeUrl,
      project: record.project.slug,
      publishableKey: record.credentials.publishableKey,
      secretKey: record.credentials.secretKey,
      signingSecret: record.credentials.signingSecret,
      mode: "cloud",
      claimUrl: record.claim.url,
    });
  }

  const configResult = writeConfigFile(
    io.cwd,
    { url: edgeUrl, project: record.project.slug },
    false,
  );

  if (asJson) {
    io.stdout(
      JSON.stringify(
        {
          ok: true,
          mode: "cloud",
          reused,
          controlUrl,
          status: record.status ?? "claimable",
          project: record.project,
          credentials: record.credentials,
          claim: record.claim,
          limits: record.limits ?? null,
          envFile: envResult?.path ?? null,
          frameworks: envResult?.frameworks ?? [],
          configFile: configResult.path,
        },
        null,
        2,
      ),
    );
  } else {
    const expiresAt = record.claim.expiresAt ?? record.project.expiresAt ?? null;
    const lines = [
      reused
        ? `Reusing active Andromedus Cloud sandbox (${record.status ?? "claimable"})`
        : `Provisioned temporary Andromedus Cloud sandbox (no account required)`,
      "",
      `  Edge URL:        ${edgeUrl}`,
      `  Project:         ${record.project.slug}`,
      `  Publishable key: ${record.credentials.publishableKey}`,
      `  Secret key:      ${record.credentials.secretKey}`,
      `  JWT secret:      ${record.credentials.signingSecret}`,
    ];
    if (expiresAt) {
      lines.push(`  Expires at:      ${expiresAt}`);
    }
    if (envResult) {
      const fwSuffix = envResult.frameworks.length > 0 ? ` (${envResult.frameworks.join(", ")})` : "";
      lines.push("", `  Updated env:     ${envResult.path}${fwSuffix}`);
    }
    lines.push(`  Updated config:  ${configResult.path}`);
    lines.push(
      "",
      `  Claim URL:       ${record.claim.url}`,
      "  Open the Claim URL in your browser to keep this project permanently, or run `andromedus claim` to check status.",
    );
    io.stdout(lines.join("\n"));
  }

  return 0;
}

async function runClaimCommand(
  tokenArg: string | undefined,
  flags: Record<string, string | boolean>,
  io: CliIo,
  asJson: boolean,
): Promise<number> {
  const fetchFn = io.fetch ?? globalThis.fetch;
  if (!fetchFn) {
    throw new Error("No `fetch` implementation available in this runtime.");
  }

  const branch = flagString(flags, "preview");
  const cached = branch ? requirePreview(io.cwd, branch, flags, true) : loadCachedCloudSandbox(io.cwd);
  if (branch && tokenArg) throw new Error("Provide either a claim token or --preview <branch>.");
  const token = tokenArg?.trim() || cached?.claim.token;
  if (!token) {
    throw new Error(
      "Missing claim token. Pass a token (`andromedus claim <token>`) or run `andromedus dev --cloud` first.",
    );
  }

  const controlUrl = branch ? cached!.controlUrl : resolveControlUrl(flags, io, cached?.controlUrl);
  const res = await fetchFn(`${controlUrl}/api/live/claim/${encodeURIComponent(token)}`, {
    method: "GET", redirect: "error", signal: AbortSignal.timeout(15000),
    headers: { Accept: "application/json" },
  });
  const body = await safeParseJsonResponse<ClaimStatusResponse>(res);

  if (!res.ok && !body?.status) {
    if (res.status === 410) {
      const fallback = {
        status: "expired",
        token,
        projectSlug: cached?.project.slug ?? null,
        expiresAt: cached?.claim.expiresAt ?? cached?.project.expiresAt ?? null,
        claimUrl: cached?.claim.url ?? `${controlUrl}/claim/${token}`,
      };
      if (asJson) {
        io.stdout(JSON.stringify(fallback, null, 2));
      } else {
        io.stdout(`Status:     expired`);
        if (fallback.projectSlug) io.stdout(`Project:    ${fallback.projectSlug}`);
        io.stdout(`Claim URL:  ${fallback.claimUrl}`);
      }
      return 0;
    }
    const detail = body?.message ?? body?.error ?? `HTTP ${res.status}`;
    throw new Error(`Failed to check claim status: ${detail}`);
  }

  const status = body?.status ?? "claimable";
  const projectSlug = body?.project?.slug ?? body?.projectSlug ?? cached?.project.slug ?? null;
  const expiresAt = status === "claimed" ? null : body?.expiresAt ?? body?.claim?.expiresAt ?? body?.project?.expiresAt ?? cached?.claim.expiresAt ?? null;
  const claimedAt = body?.claimedAt ?? body?.project?.claimedAt ?? null;
  const claimUrl = body?.claim?.url ?? body?.claimUrl ?? body?.url ?? cached?.claim.url ?? `${controlUrl}/claim/${token}`;

  const output = {
    status,
    token,
    projectSlug,
    expiresAt,
    claimedAt,
    ...(body?.disconnectPending && { disconnectPending: true }),
    claimUrl,
    ...(body?.project ? { project: body.project } : {}),
  };

  if (asJson) {
    io.stdout(JSON.stringify(output, null, 2));
  } else {
    io.stdout(`Status:     ${status}`);
    if (projectSlug) io.stdout(`Project:    ${projectSlug}`);
    if (expiresAt) io.stdout(`Expires at: ${expiresAt}`);
    if (claimedAt) io.stdout(`Claimed at: ${claimedAt}`);
    if (status === "claimable") io.stdout(`Claim URL:  ${claimUrl}`);
    if (body?.disconnectPending) {
      io.stdout("Project paused. Sign in as the owner to finish closing sandbox sessions: " + claimUrl);
    } else if (status === "claimed") {
      io.stdout("Create a new Server key in the project console. Check for and revoke any pre-claim credentials.");
      if (branch) io.stdout(`Set ANDROMEDUS_CLAIMED_KEY in your shell, then run andromedus deploy --app --claimed ${JSON.stringify(branch)}.`);
    }
  }

  return 0;
}

async function runCodegenCommand(flags: Record<string, string | boolean>, io: CliIo, asJson: boolean): Promise<number> {
  const cfg = resolveRuntimeConfig(flags, io);
  const fnDir = resolveFunctionsDir(io.cwd, cfg.functionsDir);
  if (!fnDir) {
    throw new Error(
      "No Andromedus functions directory found. Pass --dir <dir> or run `andromedus init --backend`.",
    );
  }
  const check = flags.check === true;
  const result = runCodegen(fnDir, { check });

  if (asJson) {
    io.stdout(JSON.stringify({ ok: !check || result.upToDate, check, ...result }, null, 2));
  } else if (check) {
    if (result.upToDate) {
      io.stdout(`Codegen up to date (${result.files.length} files in ${result.dir}).`);
    } else {
      io.stderr(`Codegen out of date in ${result.dir}:`);
      for (const file of result.changedFiles) {
        io.stderr(`  - ${file}`);
      }
    }
  } else if (result.changedFiles.length === 0) {
    io.stdout(`Codegen up to date (${result.moduleCount} modules in ${result.dir}).`);
  } else {
    io.stdout(`Generated ${result.changedFiles.length} file(s) in ${result.dir}:`);
    for (const file of result.changedFiles) {
      io.stdout(`  - ${file}`);
    }
  }

  return check && !result.upToDate ? 1 : 0;
}

async function runFnCommand(
  sub: string | undefined,
  arg1: string | undefined,
  arg2: string | undefined,
  flags: Record<string, string | boolean>,
  io: CliIo,
  asJson: boolean,
): Promise<number> {
  const cfg = resolveRuntimeConfig(flags, io);

  if (sub === "list") {
    let manifest: Record<string, unknown> | null = null;
    let source: "server" | "local" = "server";

    if (cfg.project && cfg.secretKey) {
      try {
        const server = createLiveServer({
          url: cfg.url,
          project: cfg.project,
          secretKey: cfg.secretKey,
          fetch: io.fetch,
        });
        manifest = await server.fn.manifest();
        source = "server";
      } catch {
        manifest = null;
      }
    }

    if (!manifest) {
      const localDir = resolveFunctionsDir(io.cwd, cfg.functionsDir);
      if (!localDir) {
        throw new Error(
          "Could not fetch manifest from server and no local functions directory was found. Start `andromedus dev`, configure credentials, or pass --dir <dir>.",
        );
      }
      const local = await loadLocalBackendSnapshot(io.cwd, cfg.functionsDir);
      manifest = local.manifest as unknown as Record<string, unknown>;
      source = "local";
    }

    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, source, manifest }, null, 2));
      return 0;
    }

    const queries = Array.isArray(manifest.queries) ? (manifest.queries as BackendFunctionManifestEntry[]) : [];
    const mutations = Array.isArray(manifest.mutations) ? (manifest.mutations as BackendFunctionManifestEntry[]) : [];
    const actions = Array.isArray(manifest.actions) ? (manifest.actions as BackendFunctionManifestEntry[]) : [];
    const httpRoutes = Array.isArray(manifest.httpRoutes) ? (manifest.httpRoutes as BackendHttpRouteManifestEntry[]) : [];
    const crons = Array.isArray(manifest.crons) ? (manifest.crons as BackendCronManifestEntry[]) : [];
    const queues = Array.isArray(manifest.queues) ? (manifest.queues as BackendQueueManifestEntry[]) : [];
    const workflows = Array.isArray(manifest.workflows) ? (manifest.workflows as BackendWorkflowManifestEntry[]) : [];

    const lines: string[] = [`Andromedus functions (${source})`];
    const pushSection = (title: string, items: string[]) => {
      lines.push("", `${title} (${items.length}):`);
      if (items.length === 0) {
        lines.push("  (none)");
      } else {
        for (const item of items) lines.push(`  • ${item}`);
      }
    };

    pushSection("Queries", queries.map((q) => `${q.path}${q.visibility === "internal" ? " [internal]" : ""}`));
    pushSection("Mutations", mutations.map((m) => `${m.path}${m.visibility === "internal" ? " [internal]" : ""}`));
    pushSection("Actions", actions.filter(a => !a.computeCpuMs).map((a) => `${a.path}${a.visibility === "internal" ? " [internal]" : ""}`));
    const computations = actions.filter(a => a.computeCpuMs);
    if (computations.length) pushSection("Compute", computations.map(a => `${a.path} (${a.computeCpuMs} ms CPU)${a.visibility === "internal" ? " [internal]" : ""}`));
    pushSection(
      "HTTP Routes",
      httpRoutes.map((r) => `${r.method} ${r.path ?? `${r.pathPrefix ?? ""}*`}`),
    );
    pushSection(
      "Crons",
      crons.map((c) =>
        `${c.name} -> ${c.functionPath} (${c.schedule.type === "interval" ? `every ${c.schedule.intervalMs}ms` : c.schedule.expression})`,
      ),
    );
    if (queues.length > 0) {
      pushSection("Queues", queues.map((q) => `${q.name} (${q.path})`));
    }
    if (workflows.length > 0) {
      pushSection("Workflows", workflows.map((w) => `${w.name} (${w.path})`));
    }

    io.stdout(lines.join("\n"));
    return 0;
  }

  if (sub === "run") {
    if (!arg1) {
      throw new Error("Usage: andromedus fn run <path> [json-args] [--kind query|mutation|action|compute]");
    }
    const rawArgs = arg2 ?? flagString(flags, "args");
    const parsedArgs = rawArgs !== undefined ? parseJsonArg(rawArgs, "[json-args]") : {};
    if (parsedArgs === null || typeof parsedArgs !== "object" || Array.isArray(parsedArgs)) {
      throw new Error("Function arguments must be a JSON object.");
    }
    const fnArgs = parsedArgs as Record<string, unknown>;
    const server = requireServerClient(flags, io);

    let kind = flagString(flags, "kind") as "query" | "mutation" | "action" | "compute" | undefined;
    if (kind !== undefined && kind !== "query" && kind !== "mutation" && kind !== "action" && kind !== "compute") {
      throw new Error(`Invalid --kind ${JSON.stringify(kind)}. Expected "query", "mutation", "action", or "compute".`);
    }

    let resolvedPath = arg1;
    if (!kind) {
      const manifest = await server.fn.manifest();
      const candidates = [arg1];
      if (!arg1.includes(":") && arg1.includes(".")) {
        const lastDot = arg1.lastIndexOf(".");
        candidates.push(`${arg1.slice(0, lastDot)}:${arg1.slice(lastDot + 1)}`);
      }
      const matchInList = (list: unknown): string | null => {
        if (!Array.isArray(list)) return null;
        for (const item of list) {
          if (item && typeof item === "object" && typeof (item as { path?: unknown }).path === "string") {
            const p = (item as { path: string }).path;
            if (candidates.includes(p)) return p;
          }
        }
        return null;
      };

      const matchedQ = matchInList(manifest.queries);
      const matchedM = matchInList(manifest.mutations);
      const matchedA = matchInList(manifest.actions);
      if (matchedQ) {
        kind = "query";
        resolvedPath = matchedQ;
      } else if (matchedM) {
        kind = "mutation";
        resolvedPath = matchedM;
      } else if (matchedA) {
        kind = Array.isArray(manifest.actions) && manifest.actions.some(
          a => a?.path === matchedA && a.computeCpuMs !== undefined,
        ) ? "compute" : "action";
        resolvedPath = matchedA;
      } else if (Array.isArray(manifest.functions)) {
        for (const item of manifest.functions as Array<{ path?: string; kind?: string }>) {
          if (item.path && candidates.includes(item.path)) {
            if (item.kind === "query" || item.kind === "mutation" || item.kind === "action") {
              kind = item.kind;
              resolvedPath = item.path;
              break;
            }
          }
        }
      }

      if (!kind) {
        throw new Error(
          `Function ${JSON.stringify(arg1)} was not found in the server manifest. Pass --kind query|mutation|action|compute to invoke explicitly.`,
        );
      }
    }

    const value = kind === "compute"
      ? await server.fn.compute(resolvedPath, fnArgs)
      : await server.fn[kind](resolvedPath, fnArgs);
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, kind, path: resolvedPath, value }, null, 2));
    } else {
      io.stdout(JSON.stringify(value, null, 2));
    }
    return 0;
  }

  throw new Error("Unknown fn subcommand. Use: list or run.");
}

async function schemaBaseline(cfg: ReturnType<typeof resolveRuntimeConfig>, io: CliIo) {
  if (!cfg.secretKey) return { previousSnapshot: null, source: "empty", version: null };
  if (!cfg.project) throw Error("Set the target project for the configured schema key.");
  const server = createLiveServer({ url: cfg.url, project: cfg.project, secretKey: cfg.secretKey, fetch: io.fetch });
  const current = await server.schema.get().catch(() => {
    throw Error("Cannot read the remote schema. Check the endpoint, project and server key before planning a migration.");
  });
  const previousSnapshot = normalizeSchemaSnapshot(current.snapshot);
  if (!Number.isSafeInteger(current.version) || current.version < 0 ||
      (!previousSnapshot && (current.version !== 0 || current.snapshot !== null || current.tables?.length)))
    throw Error("Incomplete remote schema. Refusing to plan against an empty database.");
  return { previousSnapshot, source: "remote", version: current.version };
}

async function runSchemaCommand(
  sub: string | undefined,
  flags: Record<string, string | boolean>,
  io: CliIo,
  asJson: boolean,
): Promise<number> {
  const cfg = resolveRuntimeConfig(flags, io);

  if (sub === "diff") {
    const dialectRaw = flagString(flags, "dialect") ?? "sqlite";
    if (dialectRaw !== "sqlite" && dialectRaw !== "postgres") {
      throw new Error(`Invalid --dialect ${JSON.stringify(dialectRaw)}. Expected "sqlite" or "postgres".`);
    }
    const dialect: SqlDialect = dialectRaw;

    const local = await loadLocalBackendSnapshot(io.cwd, cfg.functionsDir);
    if (!local.loaded.schema) {
      const schemaErr = local.loaded.errors.find((e) => e.file.startsWith("schema."));
      if (schemaErr) {
        throw new Error(`Failed to load ${schemaErr.file}: ${schemaErr.message}`);
      }
      throw new Error(`No schema.ts found in ${local.functionsDir}.`);
    }

    const { previousSnapshot, source, version } = await schemaBaseline(cfg, io);

    const diff = diffSchemas(previousSnapshot, local.loaded.schema.toSnapshot(), dialect);

    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, dialect, source, version, ...diff }, null, 2));
      return 0;
    }

    const lines: string[] = [`Schema diff (${dialect}, base: ${source})`];
    if (diff.statements.length === 0 && diff.destructiveChanges.length === 0) {
      lines.push("  (no schema changes)");
    } else {
      if (diff.statements.length > 0) {
        lines.push("", "SQL statements:");
        for (const stmt of diff.statements) {
          lines.push(`  ${stmt};`);
        }
      }
      if (diff.warnings.length > 0) {
        lines.push("", "Warnings:");
        for (const w of diff.warnings) {
          lines.push(`  ! ${w}`);
        }
      }
      if (diff.destructiveChanges.length > 0) {
        lines.push("", `Destructive changes skipped (${diff.destructiveChanges.length}):`);
        for (const d of diff.destructiveChanges) {
          lines.push(`  ✗ ${d.detail}`);
        }
      }
    }
    io.stdout(lines.join("\n"));
    return 0;
  }

  if (sub === "push") {
    const local = await loadLocalBackendSnapshot(io.cwd, cfg.functionsDir);
    if (!local.loaded.schema) {
      const schemaErr = local.loaded.errors.find((e) => e.file.startsWith("schema."));
      if (schemaErr) {
        throw new Error(`Failed to load ${schemaErr.file}: ${schemaErr.message}`);
      }
      throw new Error(`No schema.ts found in ${local.functionsDir}.`);
    }
    const expectedVersion = parseExpectedVersionFlag(flags);
    const allowBreaking = flags["allow-breaking"] === true;
    const applyOpts: ApplySchemaOptions | undefined =
      expectedVersion !== undefined || allowBreaking
        ? {
            ...(expectedVersion !== undefined ? { expectedVersion } : {}),
            ...(allowBreaking ? { allowBreaking: true } : {}),
          }
        : undefined;
    const server = requireServerClient(flags, io);
    const result = await applySchemaCompatible(
      server,
      local.loaded.schema,
      cfg.secretKey!,
      io.fetch,
      applyOpts,
    );

    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, ...result }, null, 2));
      return 0;
    }

    const lines = [
      `Schema applied (version ${result.version})`,
      `  Tables:     ${result.tables.length > 0 ? result.tables.join(", ") : "(none)"}`,
      `  Statements: ${result.appliedStatements.length}`,
    ];
    for (const stmt of result.appliedStatements) {
      lines.push(`    ${stmt};`);
    }
    if (result.warnings.length > 0) {
      lines.push("", "  Warnings:");
      for (const w of result.warnings) lines.push(`    ! ${w}`);
    }
    if (result.destructiveChanges.length > 0) {
      lines.push("", "  Destructive changes skipped:");
      for (const d of result.destructiveChanges) lines.push(`    ✗ ${formatDestructiveItem(d)}`);
    }
    io.stdout(lines.join("\n"));
    return 0;
  }

  if (sub === "history") {
    const limit = parsePositiveIntFlag(flags, "limit");
    const server = requireServerClient(flags, io);
    const history = await server.schema.history(limit);
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, history }, null, 2));
      return 0;
    }
    if (history.length === 0) {
      io.stdout("(no schema history)");
      return 0;
    }
    const lines = [`Schema history (${history.length} revision(s)):`];
    for (const entry of history) {
      const ts = typeof entry.appliedAt === "number" ? new Date(entry.appliedAt).toISOString() : "-";
      const stmtCount = Array.isArray(entry.statements) ? entry.statements.length : 0;
      lines.push(`  • v${entry.version} [${entry.level}] ${ts} — ${stmtCount} statement(s)`);
    }
    io.stdout(lines.join("\n"));
    return 0;
  }

  if (sub === "check") {
    const local = await loadLocalBackendSnapshot(io.cwd, cfg.functionsDir);
    if (!local.loaded.schema) {
      const schemaErr = local.loaded.errors.find((e) => e.file.startsWith("schema."));
      if (schemaErr) {
        throw new Error(`Failed to load ${schemaErr.file}: ${schemaErr.message}`);
      }
      throw new Error(`No schema.ts found in ${local.functionsDir}.`);
    }

    const { previousSnapshot, source, version } = await schemaBaseline(cfg, io);

    const report = validateSchemaCompatibility(previousSnapshot, local.loaded.schema.toSnapshot());
    const ok = report.level !== "breaking";

    if (asJson) {
      io.stdout(JSON.stringify({ ok, source, version, ...report }, null, 2));
      return ok ? 0 : 1;
    }

    const lines = [`Schema compatibility: ${report.level} (base: ${source})`];
    if (report.issues.length === 0) {
      lines.push("  ✓ No compatibility issues detected.");
    } else {
      if (report.breakingChanges.length > 0) {
        lines.push("", `  Breaking changes (${report.breakingChanges.length}):`);
        for (const issue of report.breakingChanges) {
          lines.push(`    ✗ [${issue.kind}] ${issue.message}`);
        }
      }
      if (report.backfillColumns.length > 0) {
        lines.push("", `  Requires backfill (${report.backfillColumns.length}):`);
        for (const issue of report.backfillColumns) {
          lines.push(`    ! [${issue.kind}] ${issue.message}`);
        }
      }
    }
    io.stdout(lines.join("\n"));
    return ok ? 0 : 1;
  }

  if (sub === "status") {
    const server = requireServerClient(flags, io);
    const info = await server.schema.get();
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, ...info }, null, 2));
      return 0;
    }

    const lines = [
      `Schema version: ${info.version}`,
      `Updated at:     ${info.updatedAt ? new Date(info.updatedAt).toISOString() : "(never)"}`,
      `Tables (${info.tables.length}):`,
    ];
    if (info.tables.length === 0) {
      lines.push("  (none)");
    } else {
      for (const t of info.tables) {
        const meta: string[] = [`${t.rowCount} row(s)`];
        if (typeof t.columns === "number") meta.push(`${t.columns} cols`);
        if (typeof t.indexes === "number") meta.push(`${t.indexes} indexes`);
        lines.push(`  • ${t.name} (${meta.join(", ")})`);
      }
    }
    io.stdout(lines.join("\n"));
    return 0;
  }

  throw new Error("Unknown schema subcommand. Use: diff, push, status, history, or check.");
}

function isLogEntryError(entry: FunctionLogEntry): boolean {
  if ("ok" in entry && entry.ok === false) return true;
  if (typeof entry.status === "string" && entry.status.toLowerCase() === "error") return true;
  if (typeof entry.error === "string" && entry.error.length > 0) return true;
  return false;
}

async function runLogsCommand(flags: Record<string, string | boolean>, io: CliIo, asJson: boolean): Promise<number> {
  const limitRaw = flagString(flags, "limit");
  let limit: number | undefined;
  if (limitRaw !== undefined) {
    limit = Number(limitRaw);
    if (!Number.isInteger(limit) || limit <= 0) {
      throw new Error(`Invalid --limit value ${JSON.stringify(limitRaw)}. Expected a positive integer.`);
    }
  }
  const kind = flagString(flags, "kind");
  const path = flagString(flags, "path");
  const onlyErrors = flags.errors === true;

  const server = requireServerClient(flags, io);
  const fetchLogs = () => server.fn.logs({
    ...(limit !== undefined ? { limit: onlyErrors ? Math.max(limit * 4, 200) : limit } : {}),
    ...(kind ? { kind } : {}),
    ...(path ? { path } : {}),
    ...(onlyErrors ? { status: "error" } : {}),
  });

  let logs = await fetchLogs();
  if (flags.follow) {
    let seen = new Set<string>();
    const stop = new AbortController();
    const onStop = () => stop.abort();
    io.signal?.addEventListener("abort", onStop, {once:true});
    process.once("SIGINT", onStop);
    process.once("SIGTERM", onStop);
    try {
      while (!stop.signal.aborted && !io.signal?.aborted) {
        const current = new Set<string>();
        const batch = onlyErrors ? logs.filter(isLogEntryError) : logs;
        for (const entry of batch.slice(0,limit).sort((a,b)=>a.ts-b.ts)) {
          const key = entry.id ?? JSON.stringify([entry.path,entry.ts,entry.kind,entry.status,entry.traceId]);
          current.add(key);
          if (!seen.has(key)) io.stdout(asJson ? JSON.stringify(entry) : entry.status+" "+entry.path+" "+(entry.traceId??""));
        }
        seen = current;
        await new Promise(resolve=>setTimeout(resolve,1500));
        if (!stop.signal.aborted) logs = await fetchLogs();
      }
    } finally {
      io.signal?.removeEventListener("abort",onStop);
      process.off("SIGINT",onStop);
      process.off("SIGTERM",onStop);
    }
    return 0;
  }
  if (onlyErrors) {
    logs = logs.filter(isLogEntryError);
    if (limit !== undefined) {
      logs = logs.slice(0, limit);
    }
  }

  if (asJson) {
    io.stdout(JSON.stringify({ ok: true, logs }, null, 2));
    return 0;
  }

  if (logs.length === 0) {
    io.stdout("(no logs)");
    return 0;
  }

  for (const entry of logs) {
    const ts = typeof entry.ts === "number" ? new Date(entry.ts).toISOString() : "";
    const errored = isLogEntryError(entry);
    const badge = errored ? "ERR" : "OK ";
    const dur = typeof entry.durationMs === "number" ? `${entry.durationMs}ms` : "-";
    const errSuffix = errored && entry.error ? ` — ${entry.error}` : "";
    io.stdout(`${ts} [${badge}] ${entry.kind.padEnd(10)} ${entry.path} (${dur})${errSuffix}${entry.traceId ? " · " + entry.traceId : ""}`);
  }
  return 0;
}

function maskEnvValue(value: string): string {
  return value.length === 0 ? "(empty)" : "••••••••";
}

async function runEnvCommand(
  sub: string | undefined,
  arg1: string | undefined,
  arg2: string | undefined,
  flags: Record<string, string | boolean>,
  io: CliIo,
  asJson: boolean,
): Promise<number> {
  const previewBranch = flagString(flags, "preview");
  const { path: filePath, previewSlug } = envStorePath(io.cwd, previewBranch,flagString(flags,"environment"));

  if (sub === "list") {
    const vars = readJsonEnvStore(filePath);
    const reveal = flags.reveal === true;
    const keys = Object.keys(vars).sort();
    const displayMap: Record<string, string> = {};
    for (const k of keys) {
      displayMap[k] = reveal ? vars[k]! : maskEnvValue(vars[k]!);
    }

    if (asJson) {
      io.stdout(
        JSON.stringify(
          {
            ok: true,
            preview: previewSlug,
            path: filePath,
            revealed: reveal,
            keys,
            env: displayMap,
          },
          null,
          2,
        ),
      );
      return 0;
    }

    if (keys.length === 0) {
      io.stdout(previewSlug ? `(no env variables set for preview "${previewSlug}")` : "(no env variables set)");
      return 0;
    }
    for (const k of keys) {
      io.stdout(`${k}=${displayMap[k]!}`);
    }
    return 0;
  }

  if (sub === "get") {
    if (!arg1) {
      throw new Error("Usage: andromedus env get <KEY> [--preview <branch>]");
    }
    const vars = readJsonEnvStore(filePath);
    if (!Object.prototype.hasOwnProperty.call(vars, arg1)) {
      throw new Error(`Environment variable ${JSON.stringify(arg1)} is not set.`);
    }
    const value = vars[arg1]!;
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, preview: previewSlug, key: arg1, value }, null, 2));
    } else {
      io.stdout(value);
    }
    return 0;
  }

  if (sub === "set") {
    if (!arg1) {
      throw new Error("Usage: andromedus env set <KEY> <VALUE> (or <KEY=VALUE>) [--preview <branch>]");
    }
    let key: string;
    let value: string;
    if (flags["from-env"] !== undefined) {
      const source = flagString(flags, "from-env");
      if (arg2 !== undefined || !source || !ENV_KEY_RE.test(source) || typeof io.env[source] !== "string")
        throw new Error("Set the source variable and use env set KEY --from-env NAME.");
      key = arg1;
      value = io.env[source]!;
    } else if (arg2 !== undefined) {
      key = arg1;
      value = arg2;
    } else {
      const eq = arg1.indexOf("=");
      if (eq <= 0) {
        throw new Error("Usage: andromedus env set <KEY> <VALUE> (or <KEY=VALUE>) [--preview <branch>]");
      }
      key = arg1.slice(0, eq);
      value = arg1.slice(eq + 1);
    }
    if (!ENV_KEY_RE.test(key)) {
      throw new Error(`Invalid environment variable name ${JSON.stringify(key)}.`);
    }
    const vars = readJsonEnvStore(filePath);
    vars[key] = value;
    if (previewBranch) ensurePreviewMetadata(io.cwd, previewBranch);
    writeJsonEnvStore(io.cwd, filePath, vars);

    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, preview: previewSlug, path: filePath, key }, null, 2));
    } else {
      const scope = previewSlug ? ` (preview: ${previewSlug})` : "";
      io.stdout(`Set ${key}${scope} in ${filePath}`);
    }
    return 0;
  }

  if (sub === "unset") {
    if (!arg1) {
      throw new Error("Usage: andromedus env unset <KEY> [--preview <branch>]");
    }
    const vars = readJsonEnvStore(filePath);
    const removed = Object.prototype.hasOwnProperty.call(vars, arg1);
    if (removed) {
      delete vars[arg1];
      writeJsonEnvStore(io.cwd, filePath, vars);
    }
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, preview: previewSlug, path: filePath, key: arg1, removed }, null, 2));
    } else {
      io.stdout(removed ? `Unset ${arg1}` : `${arg1} was not set`);
    }
    return 0;
  }

  throw new Error("Unknown env subcommand. Use: list, get, set, or unset.");
}

async function runExportCommand(flags: Record<string, string | boolean>, io: CliIo, asJson: boolean): Promise<number> {
  const outArg = flagString(flags, "out");
  const previewBranch = flagString(flags, "preview");
  const cfg = resolveRuntimeConfig(flags, io);
  const fetchFn = io.fetch ?? globalThis.fetch;

  let snapshot: DevExportSnapshot | Record<string, unknown> | null = null;
  let source: "server" | "local-db" = "server";

  const tryFetchExport = async (url: string, project: string, secretKey: string): Promise<boolean> => {
    if (!fetchFn) return false;
    try {
      const server = createLiveServer({ url, project, secretKey, fetch: fetchFn });
      const res = await projectFetch(fetchFn, previewBranch ? requirePreview(io.cwd, previewBranch, flags).project.id : undefined)(`${server.baseUrl}/export`, {
        method: "GET",
        headers: {
          Accept: "application/json",
          Authorization: `Bearer ${secretKey}`,
        },
      });
      if (!res.ok) return false;
      const parsed = await safeParseJsonResponse<Record<string, unknown>>(res);
      if (!parsed) return false;
      snapshot = parsed;
      source = "server";
      return true;
    } catch {
      return false;
    }
  };

  if (previewBranch) {
    const cloudPreview = loadPreviewCloudSandbox(io.cwd, previewBranch);
    if (cloudPreview) {
      requirePreview(io.cwd, previewBranch, flags);
      const edgeUrl = (cloudPreview.project.edgeUrl || cloudPreview.project.endpointUrl || DEFAULT_EDGE_URL).replace(/\/+$/, "");
      if (!await tryFetchExport(edgeUrl, cloudPreview.project.slug, cloudPreview.credentials.secretKey)) throw new Error("Could not export cloud preview.");
    }
  } else if (cfg.project && cfg.secretKey) {
    await tryFetchExport(cfg.url, cfg.project, cfg.secretKey);
  }

  if (!snapshot) {
    const dbPath = previewBranch
      ? join(previewDirPath(io.cwd, previewBranch).dir, "dev.db")
      : resolve(io.cwd, ".andromedus", "dev.db");
    const jsonFallback = resolveJsonFallbackPath(dbPath);
    if (!existsSync(dbPath) && !existsSync(jsonFallback)) {
      throw new Error(
        previewBranch
          ? `No exportable server or local database found for preview ${JSON.stringify(previewBranch)} (expected ${dbPath}).`
          : `No reachable server and no local database found at ${dbPath}.`,
      );
    }
    const storage = await createDevStorage({ dbPath, backend: "auto" });
    try {
      snapshot = storage.exportSnapshot();
      source = "local-db";
    } finally {
      storage.close();
    }
  }

  const formatted = JSON.stringify(snapshot, null, 2);

  if (outArg) {
    const outPath = isAbsolute(outArg) ? outArg : resolve(io.cwd, outArg);
    mkdirSync(dirname(outPath), { recursive: true });
    writeFileSync(outPath, `${formatted}\n`, "utf8");
    const tableNames =
      snapshot && typeof snapshot === "object" && "tables" in snapshot && snapshot.tables && typeof snapshot.tables === "object"
        ? Object.keys(snapshot.tables as Record<string, unknown>).sort()
        : [];
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, out: outPath, source, tables: tableNames }, null, 2));
    } else {
      io.stdout(`Exported snapshot (${source}) to ${outPath} (${tableNames.length} table(s))`);
    }
    return 0;
  }

  io.stdout(formatted);
  return 0;
}

type Flags = Record<string, string | boolean>;

function defaultBranch(io: CliIo) {
  return detectGitBranch(io.cwd) ?? "default";
}

function publicPreview({ cloudSandbox, ...meta }: PreviewRecord) {
  return { ...meta, ...(cloudSandbox && { cloudSandbox: { project: cloudSandbox.project } }) };
}

function requirePreview(cwd: string, branch: string, flags: Flags, allowExpired = false) {
  const { dir } = previewDirPath(cwd, branch);
  const record = loadPreviewCloudSandbox(cwd, branch);
  if (!record?.credentials?.secretKey || !record.project.id || !record.claim?.token) {
    throw new Error("Missing cloud preview for " + branch + ". Run andromedus preview --branch " + branch + " first.");
  }
  const meta = JSON.parse(readFileSync(join(dir, "preview.json"), "utf8"));
  if (meta.branch !== branch) throw new Error("Preview name collision. Use the original branch " + meta.branch);
  if (["project", "secret-key", "publishable-key", "secret", "url"].some(key => flags[key] !== undefined) ||
      (flags["control-url"] !== undefined && String(flags["control-url"]).replace(/\/+$/, "") !== record.controlUrl)) {
    throw new Error("A saved preview cannot be combined with target overrides.");
  }
  if (!allowExpired && isTimestampExpired(record.project.expiresAt)) {
    throw new Error("Preview expired. Claim status and removal are available through claim --preview and preview delete.");
  }
  return record;
}

function previewTarget(record: CloudSandboxRecord): AppTarget {
  return {
    url: (record.project.edgeUrl || record.project.endpointUrl || DEFAULT_EDGE_URL).replace(/\/+$/, ""),
    project: record.project.slug,
    publishableKey: record.credentials.publishableKey,
    secretKey: record.credentials.secretKey,
    previewId: record.project.id,
  };
}

// Only unclaimed previews may be sources. Their read is a single hub snapshot
// and the destination gets one atomic write, or nothing if the batch is too big.
async function forkData(source: AppTarget, fetchFn: FetchLike, destination: AndromedusServer) {
  const origin = createLiveServer(source);
  const snapshot = await callEdge<{tables: Record<string, Record<string, unknown>[]>}>(
    projectFetch(fetchFn, source.previewId), origin.baseUrl, source.secretKey, "/export");
  const quote = (s: string) => {
    if (!/^[A-Za-z_]\w*$/.test(s)) throw new Error("Unsupported name in fork.");
    return '"' + s + '"';
  };
  const statements = Object.entries(snapshot.tables).flatMap(([name, rows]) =>
    rows.map(row => ({
      sql: "INSERT INTO " + quote(name) + " (" + Object.keys(row).map(quote).join(",") + ") VALUES (" + Object.keys(row).map(() => "?").join(",") + ")",
      params: Object.values(row),
    })));
  if (statements.length > 100 || Buffer.byteLength(JSON.stringify({statements})) > 32 * 1024) {
    throw new Error("Fork exceeds the atomic preview limit of 100 rows or 32 KiB. Use a smaller seed.");
  }
  if (statements.length) await destination.db.mutate(statements);
}

// Only replace a saved project after the control plane confirms that it
// ended. A bad key, a claimed app or an outage must never create a new site.
async function endedPreview(record: CloudSandboxRecord, io: CliIo) {
  if (record.controlUrl !== DEFAULT_CONTROL_URL) return false;
  try {
    const response = await (io.fetch ?? fetch)(DEFAULT_CONTROL_URL + "/api/live/sandbox/receipt", {
      method: "POST", redirect: "error", signal: AbortSignal.timeout(5000),
      headers: { Authorization: "Bearer " + record.claim.token, "Content-Type": "application/json" },
      body: JSON.stringify({ projectId: record.project.id }),
    });
    if (!response.ok) return false;
    const { status } = await response.json() as { status?: string };
    return status === "killed" || status === "expired";
  } catch { return false; }
}

async function provisionPreview(branch: string, name: string, flags: Flags, io: CliIo, replace?: CloudSandboxRecord) {
  const { dir } = previewDirPath(io.cwd, branch);
  const control = resolveControlUrl(flags, io);
  ensurePreviewMetadata(io.cwd, branch);
  const lock = join(dir, "provisioning.lock");
  writeFileSync(lock, String(process.pid), { flag: "wx" });
  try {
    if (replace ? loadPreviewCloudSandbox(io.cwd, branch)?.project.id !== replace.project.id
                : existsSync(join(dir, "cloud.json"))) throw new Error("Preview changed. Retry.");
    // Projects created before the auth option retain their hosted login.
    const auth = configuredAuth(io.cwd) ?? "durango";
    const login = control === DEFAULT_CONTROL_URL && !io.fetch && !flags["no-dashboard"]
      ? await import("./launch-auth.js") : undefined;
    const token = login?.previewCredential(io);
    const locationHint = parseLocationHint(flags.region);
    const record = await provisionCloudSandbox(
      control,
      name.slice(0, 60),
      io.fetch ?? fetch,
      auth,
      undefined,
      token,
      token?.startsWith("and_cli_") ? () => login?.codePass(io) : undefined,
      locationHint,
    );
    ensurePreviewMetadata(io.cwd, branch, record);
    return record;
  } finally {
    rmSync(lock, { force: true });
  }
}

interface PreviewBuild {
  inputs: Set<string>;
  fingerprint?: string;
  version?: string;
}

// Include helpers imported from outside the functions tree, configuration and
// environment. Cache only a digest, never a copy of secret values.
export function previewFingerprint(cwd: string, dir: string, env: string, inputs: Set<string>) {
  const files = new Set([
    ...collectAllStageFiles(dir).map(file => resolve(dir, file)), ...inputs, env,
    ...["andromedus.json", "tsconfig.json", "package.json", "bun.lock", "package-lock.json", "pnpm-lock.yaml", "yarn.lock"]
      .map(file => resolve(cwd, file)),
  ]);
  const hash = createHash("sha256");
  for (const file of [...files].sort()) {
    hash.update(JSON.stringify(file));
    hash.update(existsSync(file) ? createHash("sha256").update(readFileSync(file)).digest("hex") : "-");
  }
  return hash.digest("hex");
}

async function deployApp(flags: Flags, io: CliIo, asJson: boolean, anonymous: boolean, cache?: PreviewBuild,
  replace?: CloudSandboxRecord): Promise<number> {
  const cfg = resolveRuntimeConfig(flags, io);
  const branch = anonymous ? flagString(flags, "branch") ?? defaultBranch(io) : flagString(flags, "preview");
  const input = flagString(flags, "out");
  if (flags["dry-run"]) throw new Error("Use deploy --dry-run to inspect backend changes.");
  if (flags.branch && !anonymous) throw new Error("Use --preview <branch> with deploy --app.");
  if (flags.seed && !branch) throw new Error("Only new isolated previews accept --seed.");
  if (flags.from && !branch) throw new Error("--from requires a new preview.");
  if (flags.from) requirePreview(io.cwd, String(flags.from), flags);
  let record: CloudSandboxRecord | undefined;
  let fresh = false;
  if (branch) {
    if (["project", "secret-key", "publishable-key", "secret", "url"].some(k => flags[k] !== undefined)) throw new Error("Preview targets cannot be overridden.");
    const {dir} = previewDirPath(io.cwd, branch);
    if (!replace && (existsSync(join(dir, "cloud.json")) || !anonymous)) {
      record = requirePreview(io.cwd, branch, flags, anonymous);
      if (isTimestampExpired(record.project.expiresAt)) {
        if (cache || !await endedPreview(record, io)) throw Error("Preview expired. Check claim status or choose a new branch.");
        return deployApp(flags, io, asJson, anonymous, undefined, record);
      }
    } else {
      const name = flagString(flags, "name") ?? basename(resolve(io.cwd));
      record = await provisionPreview(branch, name, flags, io, replace);
      fresh = true;
    }
  }
  if ((flags.from || flags.seed) && !fresh) throw new Error("Forking or seeding requires a fresh preview.");
  const target = record ? previewTarget(record) : {
    url: cfg.url, project: cfg.project ?? "", secretKey: cfg.secretKey ?? "", publishableKey: cfg.publishableKey ?? "",
  };
  if (!target.project || !target.secretKey || !target.publishableKey) throw new Error("App deployment requires a project, secret key and publishable key.");
  const fetchFn = projectFetch(io.fetch ?? fetch, target.previewId);
  const server = createLiveServer({...target, fetch:fetchFn});
  let initial: Release;
  try {
    initial = await callEdge<Release>(fetchFn, server.baseUrl, target.secretKey, "/hosting/reserve", {});
  } catch (error) {
    if (anonymous && !cache && record && !fresh && await endedPreview(record, io))
      return deployApp(flags, io, asJson, anonymous, undefined, record);
    throw error;
  }
  if (!asJson) io.stderr("Preparing " + initial.url);
  const fnDir = resolveFunctionsDir(io.cwd, cfg.functionsDir);
  const paired = !record && fnDir && initial.pairedReleases === true;
  if (flags.unified && !paired) throw new Error("This deployment requires a functions directory and paired release support.");
  const backend = paired ? await callEdge<{ release: string | null; version: string | null }>(
    fetchFn, server.baseUrl, target.secretKey, "/fn/release",
  ) : undefined;
  const expectedDeployment = backend ? backend.version : fnDir ? (await server.manifest.get()).version : undefined;
  const fingerprint = (inputs: Set<string>) => previewFingerprint(io.cwd, fnDir!, envStorePath(io.cwd, branch).path, inputs);
  const reuse = !paired && fnDir && cache?.version && expectedDeployment === cache.version &&
    cache.fingerprint === fingerprint(cache.inputs);
  if (fnDir && !reuse) runCodegen(fnDir);
  const credentials = Object.entries(io.env).filter(([key]) =>
    /^ANDROMEDUS_(?:(?:DEV|PROD)_)?(?:SECRET_KEY|JWT_SECRET|CLAIMED_KEY|PUBLISHABLE_KEY)$/.test(key),
  );
  const assets = await buildFrontend(io.cwd, target, input, [
    ...frontendSecretValues(io.cwd, branch ?? flagString(flags, "claimed")),
    ...credentials.filter(([key]) => !key.endsWith("PUBLISHABLE_KEY")).map(([, value]) => value),
    target.secretKey, record?.credentials.signingSecret, record?.claim.token, cfg.secretKey, cfg.jwtSecret,
  ].filter((s): s is string => !!s), flags.share === true, io.signal);
  // A publishable key determines which project's data visitors edit, including
  // in a prebuilt export where the selected environment cannot replace it.
  const foreignKeys = [
    cfg.publishableKey,
    ...credentials.filter(([key]) => key.endsWith("PUBLISHABLE_KEY")).map(([, value]) => value),
  ].filter((key): key is string => !!key && key.length >= 12 && key !== target.publishableKey);
  for (const bytes of assets.blobs.values()) {
    const keys = bytes.toString("latin1").match(/\band_pub_[0-9a-f]{32}\b/g) ?? [];
    if (keys.some(key => key !== target.publishableKey) || foreignKeys.some(key => bytes.includes(key))) {
      throw new Error("Frontend contains a different project's publishable key. Rebuild for the selected project.");
    }
  }
  const publish = await stageAssets(fetchFn, server.baseUrl, target.secretKey, assets, !flags["no-spa"], initial.release);
  let activated: Release | undefined;
  let backendVersion = reuse ? cache?.version : undefined;
  if (fnDir && !reuse) {
    const options: Flags = { ...flags, ...(branch && {preview:branch}) };
    delete options["control-url"];
    const inputs = cache ? new Set<string>() : undefined;
    const code = await runDeployCommand(options, {...io, stdout: io.stderr}, false, expectedDeployment, version => { backendVersion = version; }, inputs,
      backend ? async payload => {
        const { backend: committed, ...site } = await publish.activate<BackendActivation>(payload, backend.release);
        if (!site.release || !committed?.release || site.backendRelease !== committed.release || site.backendVersion !== committed.version)
          throw new Error("Activation unconfirmed. Run release inspect --app before retrying.");
        activated = site;
        return committed;
      } : undefined);
    if (code) throw new Error("Backend deployment failed. Frontend unchanged.");
    if (cache && inputs?.size) {
      cache.inputs = inputs;
      cache.version = backendVersion;
      cache.fingerprint = fingerprint(inputs);
    }
  }
  if (fresh && flags.from) {
    const source = previewTarget(requirePreview(io.cwd, String(flags.from), flags));
    await forkData(source, io.fetch ?? fetch, server);
  }
  if (fresh && flagString(flags, "seed")) await server.fn.mutation(String(flags.seed), {});
  const result = activated ?? await publish(backendVersion).catch((error) => {
    if (!backendVersion) throw error;
    throw new Error(
      "Backend " +
        backendVersion +
        " activated. Frontend unconfirmed. Inspect both releases before retrying. " +
        error.message,
    );
  });
  if (!result.url || !result.release) throw new Error("No active release returned.");
  const live = await (io.fetch ?? fetch)(result.url, {method:"HEAD", redirect:"error", signal:AbortSignal.timeout(15000)});
  if (live.status !== 200 || live.headers.get("x-andromedus-release") !== result.release) {
    throw new Error("Release accepted, but not confirmed at " + result.url + ". Check preview status before retrying.");
  }
  let dashboard: string | undefined;
  if (branch && record && record.controlUrl === DEFAULT_CONTROL_URL && !io.fetch && !flags["no-dashboard"]) {
    const { attachPreview } = await import("./launch-auth.js");
    dashboard = await attachPreview(io, record, branch).catch(() => undefined);
  }
  const output = {ok:true, ...result, ...(record && { public: true }), branch, project:target.project, files:assets.files.length, fresh, dashboard};
  io.stdout(asJson ? JSON.stringify(output) : [
    "Published " + result.url, "  Project: " + target.project,
    ...(result.expiresAt ? ["  Expires: " + result.expiresAt] : []),
    ...(dashboard ? ["  Manage: " + dashboard] : branch && record?.controlUrl === DEFAULT_CONTROL_URL
      ? ["  Add to dashboard: andromedus login, then andromedus preview attach " + JSON.stringify(branch)] : []),
    ...(branch ? ["  Keep this app: andromedus claim --preview " + JSON.stringify(branch)] : []),
  ].join("\n"));
  return 0;
}

const ignorePreviewPath = (part: string) =>
  part.startsWith(".") || ["node_modules", "_generated", "dist", "build"].includes(part);

// macOS reports ordinary saves as "rename", including atomic replacements.
// A changed directory entry can affect resolution of extensionless imports.
// Track membership independently of the content hashes used for bundle inputs.
export function previewTreeChanged(cwd: string) {
  const known = new Set<string>();
  function scan(dir: string) {
    for (const entry of readdirSync(dir, {withFileTypes:true})) {
      if (ignorePreviewPath(entry.name)) continue;
      const path = join(dir, entry.name);
      known.add(path);
      if (entry.isDirectory()) scan(path);
    }
  }
  scan(cwd);
  return (file: string) => {
    const path = resolve(cwd, file);
    if (!existsSync(path)) return known.delete(path);
    if (known.has(path)) return false;
    known.add(path);
    return true;
  };
}

async function watchPreview(flags: Flags, io: CliIo, asJson: boolean) {
  if (flags.once) return deployApp(flags, io, asJson, true);
  const cache: PreviewBuild = { inputs: new Set() };
  let generation = 0;
  let pending = false;
  let task: Promise<void> | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const refresh = () => {
    pending = true;
    if (task) return;
    task = (async () => {
      while (pending) {
        pending = false;
        const started = generation;
        try { await deployApp(flags, io, asJson, true, cache); }
        catch (e) { cache.version = undefined; io.stderr("Preview build failed. " + String(e)); }
        if (started !== generation) cache.version = undefined;
        countBuild();
      }
    })().finally(() => { task = undefined; });
  };
  const treeChanged = previewTreeChanged(io.cwd);
  const watcher = watch(io.cwd, { recursive: true }, (event, file) => {
    if (file && file.split(/[\\/]/).some(ignorePreviewPath)) return;
    generation++;
    if (!file || (event === "rename" && treeChanged(file))) cache.version = undefined;
    clearTimeout(timer);
    timer = setTimeout(refresh, 450);
  });
  try {
    refresh();
    await waitForShutdown(io.signal);
  } finally {
    watcher.close();
    clearTimeout(timer);
    pending = false;
    await task;
  }
  return 0;
}

async function runPreviewCommand(
  sub: string | undefined,
  arg1: string | undefined,
  flags: Record<string, string | boolean>,
  io: CliIo,
  asJson: boolean,
): Promise<number> {
  if (flags.public && sub) throw Error("Use --public with preview, without a subcommand.");
  if (!sub) return deployApp(flags, io, asJson, true);
  if (sub === "attach") {
    const branch = arg1 ?? defaultBranch(io);
    const record = requirePreview(io.cwd, branch, flags);
    const { attachPreview } = await import("./launch-auth.js");
    const dashboard = await attachPreview(io, record, branch);
    io.stdout(asJson ? JSON.stringify({ ok: true, dashboard }) : "Manage your preview at " + dashboard);
    return 0;
  }
  if (sub === "status" || sub === "rollback") {
    const record = requirePreview(io.cwd, arg1 ?? defaultBranch(io), flags);
    const t = previewTarget(record);
    const api = createLiveServer(t);
    const status = await callEdge<Release>(projectFetch(io.fetch ?? fetch, t.previewId), api.baseUrl, t.secretKey, "/hosting/" + sub, sub === "rollback" ? {} : undefined);
    io.stdout(asJson ? JSON.stringify(status) : status.url + " · " + (status.release ?? "unpublished"));
    return 0;
  }
  if (sub === "create") {
    const rawBranch = arg1?.trim() ?? detectGitBranch(io.cwd);
    if (!rawBranch) {
      throw new Error(
        "Missing branch name and could not detect git HEAD. Usage: andromedus preview create <branch> [--cloud]",
      );
    }

    checkPreviewBranch(io.cwd, rawBranch);
    const useCloud = flags.cloud === true;
    const slug = sanitizeProjectSlug(rawBranch);
    if (useCloud) {
      const { dir } = previewDirPath(io.cwd, rawBranch);
      if (existsSync(join(dir, "cloud.json"))) {
        requirePreview(io.cwd, rawBranch, flags, true);
      } else {
        const base = flagString(flags, "project") ?? loadConfigFile(io.cwd)?.config.project ?? basename(io.cwd);
        await provisionPreview(rawBranch, base + "-" + slug, flags, io);
      }
    }

    const record = ensurePreviewMetadata(io.cwd, rawBranch);

    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, preview: flags.reveal ? record : publicPreview(record) }, null, 2));
      return 0;
    }

    const lines = [
      `Created preview "${record.slug}" (branch: ${record.branch})`,
      `  DB path:   ${record.dbPath}`,
      `  Env path:  ${record.envPath}`,
    ];
    if (record.cloudSandbox) {
      const edgeUrl = (
        record.cloudSandbox.project.edgeUrl ||
        record.cloudSandbox.project.endpointUrl ||
        DEFAULT_EDGE_URL
      ).replace(/\/+$/, "");
      lines.push(
        `  Cloud URL: ${edgeUrl}`,
        `  Project:   ${record.cloudSandbox.project.slug}`,
        flags.reveal ? `  Claim URL: ${record.cloudSandbox.claim.url}` : `  Keep this app: andromedus claim --preview ${JSON.stringify(rawBranch)}`,
      );
    } else {
      lines.push("", `Run locally with: andromedus dev --preview ${JSON.stringify(rawBranch)}`);
    }
    io.stdout(lines.join("\n"));
    return 0;
  }

  if (sub === "list") {
    const root = previewsRootDir(io.cwd);
    const previews: PreviewRecord[] = [];
    if (existsSync(root)) {
      const entries = readdirSync(root, { withFileTypes: true }).sort((a, b) =>
        a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
      );
      for (const entry of entries) {
        if (!entry.isDirectory()) continue;
        const dir = join(root, entry.name);
        const metaPath = join(dir, "preview.json");
        let meta: Partial<PreviewRecord> = {};
        if (existsSync(metaPath)) {
          try {
            meta = JSON.parse(readFileSync(metaPath, "utf8")) as Partial<PreviewRecord>;
          } catch {
            meta = {};
          }
        }
        const cloudSandbox = loadPreviewCloudSandbox(io.cwd, entry.name);
        previews.push({
          branch: meta.branch ?? entry.name,
          slug: meta.slug ?? entry.name,
          createdAt: meta.createdAt ?? "",
          dbPath: meta.dbPath ?? join(dir, "dev.db"),
          envPath: meta.envPath ?? join(dir, "env.json"),
          cloud: Boolean(cloudSandbox),
          ...(cloudSandbox ? { cloudSandbox } : {}),
        });
      }
    }

    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, previews: previews.map(publicPreview) }, null, 2));
      return 0;
    }

    if (previews.length === 0) {
      io.stdout("(no previews)");
      return 0;
    }

    for (const p of previews) {
      const modeLabel = p.cloudSandbox
        ? `cloud (${p.cloudSandbox.project.slug})`
        : "local";
      io.stdout(`• ${p.slug} [branch: ${p.branch}] — ${modeLabel}`);
    }
    return 0;
  }

  if (sub === "delete") {
    if (!arg1) {
      throw new Error("Usage: andromedus preview delete <branch>");
    }
    const { slug, dir } = previewDirPath(io.cwd, arg1);
    if (!existsSync(dir)) {
      throw new Error(`Preview ${JSON.stringify(slug)} does not exist.`);
    }
    checkPreviewBranch(io.cwd, arg1);
    if (!flags["local-only"] && existsSync(join(dir, "cloud.json"))) {
      const record = requirePreview(io.cwd, arg1, flags, true);
      const res = await (io.fetch ?? fetch)(record.controlUrl + "/api/live/sandbox", {
        method: "DELETE", redirect: "error", signal: AbortSignal.timeout(30000), headers: { Authorization: "Bearer " + record.claim.token, "Content-Type": "application/json" },
        body: JSON.stringify({ projectId: record.project.id }),
      });
      if (!res.ok) throw new Error("Remote deletion failed (" + res.status + "). Kept local credentials. Use --local-only to forget a claimed app.");
    }
    rmSync(dir, { recursive: true, force: true });
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, branch: arg1, slug, deleted: true }, null, 2));
    } else {
      io.stdout(`Deleted preview "${slug}".`);
    }
    return 0;
  }

  throw new Error("Unknown preview subcommand. Use: create, list, attach, status, rollback, or delete.");
}

async function isLocalDevServer(targetUrl: string, fetchFn: FetchLike): Promise<boolean> {
  let parsed: URL;
  try {
    parsed = new URL(targetUrl);
  } catch {
    return false;
  }
  const host = parsed.hostname.toLowerCase();
  if (host !== "localhost" && host !== "127.0.0.1" && host !== "::1" && host !== "[::1]") {
    return false;
  }
  try {
    const healthUrl = new URL("/healthz", parsed.origin).toString();
    const res = await fetchFn(healthUrl, {
      method: "GET",
      headers: { Accept: "application/json" },
      signal: AbortSignal.timeout(3_000),
    });
    if (!res.ok) return false;
    const body = await safeParseJsonResponse<{
      service?: unknown;
      mode?: unknown;
      localDev?: unknown;
    }>(res);
    if (!body || typeof body !== "object") return false;
    return (
      body.service === "andromedus-dev" ||
      body.mode === "local" ||
      body.mode === "dev" ||
      body.localDev === true
    );
  } catch {
    return false;
  }
}

type BackendActivation = { version: string; release: string; schemaResult?: ApplySchemaResult | null };

async function runDeployCommand(
  flags: Flags, io: CliIo, asJson: boolean, expectedDeployment?: string | null, onBackend?: (version:string)=>void,
  inputs?: Set<string>, activate?: (payload: unknown) => Promise<BackendActivation>,
): Promise<number> {
  const cfg = resolveRuntimeConfig(flags, io);
  const dryRun = flags["dry-run"] === true;
  const previewBranch = flagString(flags, "preview");

  const fnDir = resolveFunctionsDir(io.cwd, cfg.functionsDir);
  if (!fnDir) {
    throw new Error(
      "No Andromedus functions directory found. Pass --dir <dir> or run `andromedus init --backend`.",
    );
  }

  const codegen = runCodegen(fnDir);
  const local = await loadLocalBackendSnapshot(io.cwd, fnDir);

  if (local.loaded.errors.length > 0) {
    if (asJson) {
      io.stdout(
        JSON.stringify(
          {
            ok: false,
            dryRun,
            functionsDir: fnDir,
            errors: local.loaded.errors,
          },
          null,
          2,
        ),
      );
    } else {
      io.stderr(`Deploy aborted: ${local.loaded.errors.length} error(s) loading backend modules:`);
      for (const err of local.loaded.errors) {
        io.stderr(`  - ${err.file}: ${err.message}`);
      }
    }
    return 1;
  }

  const preview = previewBranch ? requirePreview(io.cwd, previewBranch, flags) : undefined;
  const targetUrl = preview ? previewTarget(preview).url : cfg.url;
  const targetProject = preview ? preview.project.slug : cfg.project;
  const targetSecretKey = preview ? preview.credentials.secretKey : cfg.secretKey;
  const previewSlug = previewBranch ? sanitizeProjectSlug(previewBranch) : null;

  const schemaSnapshot = local.loaded.schema ? local.loaded.schema.toSnapshot() : null;
  const counts = manifestCounts(local.manifest as unknown as Record<string, unknown>);

  if (dryRun) {
    const sqlStatements = schemaSnapshot ? compileSchemaSql(schemaSnapshot, "sqlite") : [];
    const plan = {
      ok: true,
      dryRun: true,
      preview: previewSlug,
      target: {
        url: targetUrl,
        project: targetProject ?? null,
      },
      codegen,
      counts,
      schema: {
        tables: local.manifest.tables,
        statements: sqlStatements,
      },
      manifest: local.manifest,
    };

    if (asJson) {
      io.stdout(JSON.stringify(plan, null, 2));
    } else {
      const lines = [
        "Andromedus deploy dry-run",
        "",
        `  Target URL:      ${targetUrl}`,
        `  Project:         ${targetProject ?? "(not configured)"}`,
      ];
      if (previewSlug) lines.push(`  Preview:         ${previewSlug}`);
      lines.push(
        "",
        ...formatManifestSummaryLines(local.manifest),
        "",
        `  Schema SQL (${sqlStatements.length} statement(s)):`,
      );
      if (sqlStatements.length === 0) {
        lines.push("    (none)");
      } else {
        for (const stmt of sqlStatements) {
          lines.push(`    ${stmt};`);
        }
      }
      io.stdout(lines.join("\n"));
    }
    return 0;
  }

  if (!targetProject) {
    throw new Error(
      "Missing project slug for deploy. Pass --project <slug>, set ANDROMEDUS_PROJECT, or run `andromedus init`.",
    );
  }
  if (!targetSecretKey) {
    throw new Error(
      `Missing server API key for deploy. Pass --secret-key <key> or set ANDROMEDUS_SECRET_KEY (get one at ${CONSOLE_URL}).`,
    );
  }

  const scopedFetch = projectFetch(io.fetch ?? fetch, preview?.project.id);
  const server = createLiveServer({ url: targetUrl, project: targetProject, secretKey: targetSecretKey, fetch: scopedFetch });
  // Local-only `andromedus dev` loads functions from disk. Self-hosted / local workerd edge workers
  // and hosted projects must receive an executable function bundle.
  const localDev = !activate && !preview && (await isLocalDevServer(targetUrl, scopedFetch));
  const bundle = localDev ? undefined : await (await import("./bundle.js")).bundleFunctions(
    fnDir, local.manifest, inputs, local.loaded.sharedFiles,
  );
  const expectedVersion = parseExpectedVersionFlag(flags);
  const allowBreaking = flags["allow-breaking"] === true;
  const applyOpts: ApplySchemaOptions | undefined =
    expectedVersion !== undefined || allowBreaking
      ? {
          ...(expectedVersion !== undefined ? { expectedVersion } : {}),
          ...(allowBreaking ? { allowBreaking: true } : {}),
        }
      : undefined;

  let schemaResult: ApplySchemaResult | null = null;
  if (local.loaded.schema && !bundle) {
    schemaResult = await applySchemaCompatible(
      server,
      local.loaded.schema,
      targetSecretKey,
      scopedFetch,
      applyOpts,
    );
  }

  const auth = configuredAuth(io.cwd);
  const storage = loadConfigFile(io.cwd)?.config.storage;
  if (storage !== undefined && storage !== "r2" && storage !== "auto")
    throw new Error("Set storage to auto or r2 in andromedus.json.");
  const manifest = {
    ...local.manifest,
    functionsDir: basename(fnDir),
    ...(bundle && (auth || storage) && { bindings: { auth, storage } }),
  };
  const deploy = activate ?? ((payload: unknown) =>
    callEdge<BackendActivation>(scopedFetch, server.baseUrl, targetSecretKey, "/fn/deploy", payload));
  const manifestResult = bundle
    ? await deploy({
        bundle, manifest, version: manifest.version, expectedDeployment,
        schema: schemaSnapshot ? { snapshot: { version: schemaSnapshot.version, tables: Object.values(schemaSnapshot.tables) }, ...applyOpts } : undefined,
        env: flags["no-env"] ? undefined : readOptionalEnv(envStorePath(io.cwd, previewBranch ?? flagString(flags, "claimed"),flagString(flags,"environment")).path),
      })
    : await server.manifest.set(manifest, manifest.version);
  onBackend?.(manifestResult.version);
  if ("schemaResult" in manifestResult) schemaResult = manifestResult.schemaResult ?? null;
  if (bundle && schemaSnapshot && !schemaResult) throw new Error("Missing schema deployment result.");
  if (!manifestResult.version) throw new Error("Missing hosted function deployment version.");

  if (asJson) {
    io.stdout(
      JSON.stringify(
        {
          ok: true,
          dryRun: false,
          preview: previewSlug,
          target: { url: targetUrl, project: targetProject },
          codegen,
          counts,
          schemaResult,
          manifestResult,
        },
        null,
        2,
      ),
    );
  } else {
    const lines = [
      `Deployed to ${targetProject} (${targetUrl})`,
      ...(previewSlug ? [`  Preview:         ${previewSlug}`] : []),
      `  Version:         ${manifestResult.version}`,
      ...(schemaResult
        ? [
            `  Schema version:  ${schemaResult.version} (${schemaResult.appliedStatements.length} statement(s), ${schemaResult.tables.length} table(s))`,
          ]
        : []),
      ...formatManifestSummaryLines(local.manifest),
    ];
    io.stdout(lines.join("\n"));
  }
  return 0;
}

async function runCdcCommand(
  sub: string | undefined,
  flags: Record<string, string | boolean>,
  io: CliIo,
  asJson: boolean,
): Promise<number> {
  const cfg = resolveRuntimeConfig(flags, io);

  if (sub === "sql") {
    const isOutbox = flags.outbox === true;
    const isWal = flags.wal === true;
    const isFull = flags.full === true;
    const modeCount = Number(isOutbox) + Number(isWal) + Number(isFull);
    if (modeCount > 1) {
      throw new Error("Specify only one of --outbox, --wal, or --full.");
    }
    const mode: "outbox" | "wal" | "full" = isWal ? "wal" : isFull ? "full" : "outbox";

    const pgSchema = flagString(flags, "schema");
    const publicationName = flagString(flags, "publication");
    const outFile = flagString(flags, "out");
    const tablesRaw = flagString(flags, "tables");

    let tablesOrSchema: PostgresTablesInput;
    let tableNames: string[];
    let source: "tables" | "schema";

    if (tablesRaw !== undefined) {
      const parsedTables = tablesRaw
        .split(",")
        .map((t) => t.trim())
        .filter(Boolean);
      if (parsedTables.length === 0) {
        throw new Error("--tables requires at least one comma-separated table name.");
      }
      tablesOrSchema = parsedTables;
      tableNames = [...new Set(parsedTables)];
      source = "tables";
    } else {
      const local = await loadLocalBackendSnapshot(io.cwd, cfg.functionsDir);
      if (!local.loaded.schema) {
        const schemaErr = local.loaded.errors.find((e) => e.file.startsWith("schema."));
        if (schemaErr) {
          throw new Error(`Failed to load ${schemaErr.file}: ${schemaErr.message}`);
        }
        throw new Error(
          `No schema.ts found in ${local.functionsDir}. Pass --tables t1,t2 or create schema.ts.`,
        );
      }
      tablesOrSchema = local.loaded.schema;
      tableNames = Object.keys(local.loaded.schema.tables).sort();
      source = "schema";
    }

    let statements: string[];
    if (mode === "wal") {
      statements = generatePostgresPublicationSql(tablesOrSchema, {
        ...(pgSchema ? { schema: pgSchema } : {}),
        ...(publicationName ? { publicationName } : {}),
      });
    } else if (mode === "full") {
      statements = generatePostgresFullSetupSql(tablesOrSchema, {
        ...(pgSchema ? { schema: pgSchema } : {}),
      });
    } else {
      statements = [
        ...generatePostgresOutboxSql(pgSchema ? { schema: pgSchema } : {}),
        ...attachPostgresOutboxTriggersSql(tablesOrSchema, pgSchema ? { schema: pgSchema } : {}),
      ];
    }

    const sql = statements.map((stmt) => `${stmt};`).join("\n\n");

    if (outFile) {
      const outPath = resolve(io.cwd, outFile);
      mkdirSync(dirname(outPath), { recursive: true });
      writeFileSync(outPath, `${sql}\n`, "utf8");
      if (asJson) {
        io.stdout(
          JSON.stringify(
            {
              ok: true,
              mode,
              source,
              schema: pgSchema ?? "public",
              ...(mode === "wal" ? { publication: publicationName ?? "andromedus_pub" } : {}),
              tables: tableNames,
              statements,
              outPath,
            },
            null,
            2,
          ),
        );
      } else {
        io.stdout(
          `Wrote Postgres ${mode} SQL (${statements.length} statement(s) for ${tableNames.length} table(s)) to ${outPath}`,
        );
      }
      return 0;
    }

    if (asJson) {
      io.stdout(
        JSON.stringify(
          {
            ok: true,
            mode,
            source,
            schema: pgSchema ?? "public",
            ...(mode === "wal" ? { publication: publicationName ?? "andromedus_pub" } : {}),
            tables: tableNames,
            statements,
            sql,
          },
          null,
          2,
        ),
      );
    } else {
      io.stdout(sql);
    }
    return 0;
  }

  if (sub === "status") {
    const server = requireServerClient(flags, io);
    const shardKey = flagString(flags, "shard");
    const hub = flagString(flags, "hub");
    const routing =
      shardKey || hub
        ? { ...(hub ? { hub } : {}), ...(shardKey ? { shardKey } : {}) }
        : undefined;
    const status = await server.cdc.status(routing);

    if (asJson) {
      io.stdout(JSON.stringify(status, null, 2));
      return 0;
    }

    const r = status.reactivity;
    const lines = [
      "Andromedus CDC & Reactivity Status",
      "",
      `  Latest change-log seq: ${status.latestSeq}`,
      `  Active CDC cursors:    ${status.cursors.length}`,
    ];
    for (const cursor of status.cursors) {
      const cursorStr = cursor.cursor ?? "(none)";
      lines.push(`    • ${cursor.source}: cursor=${cursorStr}, lastSeq=${cursor.lastSeq}`);
    }
    lines.push(
      "",
      "  Reactivity:",
      `    Active subscriptions:  ${r.activeSubscriptions} (${r.indexedTables} indexed table(s))`,
      `    Changes processed:     ${r.totalChangesProcessed}`,
      `    Deltas pushed:         ${r.totalDeltasPushed}`,
      `    Invalidations pushed:  ${r.totalInvalidationsPushed}`,
      `    Skipped non-matching:  ${r.totalSkippedNonMatching}`,
    );
    io.stdout(lines.join("\n"));
    return 0;
  }

  throw new Error("Unknown cdc subcommand. Use: sql or status.");
}

async function runSnapshotCommand(
  sub: string | undefined,
  arg1: string | undefined,
  flags: Record<string, string | boolean>,
  io: CliIo,
  asJson: boolean,
): Promise<number> {
  const server = requireServerClient(flags, io);
  const shardKey = flagString(flags, "shard");
  const hub = flagString(flags, "hub");
  const routing =
    shardKey || hub
      ? { ...(hub ? { hub } : {}), ...(shardKey ? { shardKey } : {}) }
      : undefined;

  if (sub === "create") {
    const label = arg1 ?? flagString(flags, "label");
    const snapshot = await server.snapshots.create(label, routing);
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, snapshot }, null, 2));
      return 0;
    }
    const ts = typeof snapshot.createdAt === "number" ? new Date(snapshot.createdAt).toISOString() : "-";
    const lines = [
      `Created snapshot ${snapshot.id}`,
      ...(snapshot.label ? [`  Label:          ${snapshot.label}`] : []),
      `  Schema version: ${snapshot.schemaVersion}`,
      `  Tables / rows:  ${snapshot.tableCount} table(s), ${snapshot.rowCount} row(s)`,
      `  Size:           ${snapshot.sizeBytes} byte(s)`,
      `  Created at:     ${ts}`,
    ];
    io.stdout(lines.join("\n"));
    return 0;
  }

  if (sub === "list") {
    const limit = parsePositiveIntFlag(flags, "limit");
    const snapshots = await server.snapshots.list(limit, routing);
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, snapshots }, null, 2));
      return 0;
    }
    if (snapshots.length === 0) {
      io.stdout("(no snapshots)");
      return 0;
    }
    const lines = [`Snapshots (${snapshots.length}):`];
    for (const snap of snapshots) {
      const ts = typeof snap.createdAt === "number" ? new Date(snap.createdAt).toISOString() : "-";
      const labelPart = snap.label ? ` "${snap.label}"` : "";
      lines.push(
        `  • ${snap.id}${labelPart} (v${snap.schemaVersion}, ${snap.tableCount} table(s), ${snap.rowCount} row(s), ${snap.sizeBytes}B, ${ts})`,
      );
    }
    io.stdout(lines.join("\n"));
    return 0;
  }

  if (sub === "restore") {
    if (!arg1) {
      throw new Error("Usage: andromedus snapshot restore <snapshotId>");
    }
    const result = await server.snapshots.restore(arg1, routing);
    if (asJson) {
      io.stdout(JSON.stringify(result, null, 2));
      return 0;
    }
    const lines = [
      `Restored snapshot ${result.snapshotId}`,
      `  Schema version: ${result.schemaVersion}`,
      `  Tables:         ${result.restoredTables.length > 0 ? result.restoredTables.join(", ") : "(none)"}`,
      `  Rows restored:  ${result.restoredRows}`,
    ];
    io.stdout(lines.join("\n"));
    return 0;
  }

  throw new Error("Unknown snapshot subcommand. Use: create, list, or restore.");
}

// The Worker hub's in-flight body budget is lower than the router's 50 MiB limit.
const SINGLE_UPLOAD_BYTES = 48 * 1024 ** 2;

async function uploadStorageFile(
  storage: AndromedusStorageClient,
  path: string,
  contentType: string,
  access?: StorageAccess,
  routing?: LiveRoutingOptions,
) {
  const options = { contentType, access, metadata: { filename: basename(path) } };
  const file = await open(path, "r");
  try {
    const stat = await file.stat();
    if (!stat.isFile()) throw new Error("Storage uploads require a regular file.");
    const size = stat.size;
    // File reads may be short. R2 needs equal-sized parts except for the last.
    async function readBytes(length: number) {
      const bytes = new Uint8Array(length);
      for (let offset = 0; offset < length;) {
        const { bytesRead } = await file.read(bytes, offset, length - offset, null);
        if (!bytesRead) throw new Error("File was truncated during upload.");
        offset += bytesRead;
      }
      return bytes;
    }
    if (size <= SINGLE_UPLOAD_BYTES) {
      return await storage.upload(await readBytes(size), options, routing);
    }

    const { uploadId, maxPartBytes } = await storage.createMultipart(options, routing);
    try {
      // Older Workers omit maxPartBytes. Keep memory bounded and stay below 10,000 parts.
      const limit = maxPartBytes ?? SINGLE_UPLOAD_BYTES;
      const partSize = Math.min(limit, SINGLE_UPLOAD_BYTES, Math.max(8 * 1024 ** 2, Math.ceil(size / 10_000)));
      if (!Number.isSafeInteger(partSize) || partSize <= 0 || Math.ceil(size / partSize) > 10_000) {
        throw new Error("Cannot upload this file within the server's multipart limits.");
      }
      const parts: { partNumber: number; etag: string }[] = [];
      for (let offset = 0; offset < size; offset += partSize) {
        const bytes = await readBytes(Math.min(partSize, size - offset));
        const partNumber = parts.length + 1;
        const { etag } = await storage.uploadPart(uploadId, partNumber, bytes, routing);
        parts.push({ partNumber, etag });
      }
      return await storage.completeMultipart(uploadId, parts, routing);
    } catch (error) {
      await storage.abortMultipart(uploadId, routing).catch(() => {});
      throw error;
    }
  } finally {
    await file.close();
  }
}

async function runStorageCommand(
  sub: string | undefined,
  arg1: string | undefined,
  flags: Record<string, string | boolean>,
  io: CliIo,
  asJson: boolean,
): Promise<number> {
  const server = requireServerClient(flags, io, sub === "upload" ? 120_000 : undefined);
  const shardKey = flagString(flags, "shard");
  const hub = flagString(flags, "hub");
  const routing =
    shardKey || hub
      ? { ...(hub ? { hub } : {}), ...(shardKey ? { shardKey } : {}) }
      : undefined;

  if (sub === "list") {
    const limit = parsePositiveIntFlag(flags, "limit");
    const prefix = flagString(flags, "prefix");
    const files = await server.storage.list(
      {
        ...(limit !== undefined ? { limit } : {}),
        ...(prefix !== undefined ? { prefix } : {}),
      },
      routing,
    );
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, files }, null, 2));
      return 0;
    }
    if (files.length === 0) {
      io.stdout("(no storage files)");
      return 0;
    }
    const lines = [`Storage files (${files.length}):`];
    for (const file of files) {
      const ts = typeof file.createdAt === "number" ? new Date(file.createdAt).toISOString() : "-";
      lines.push(
        `  • ${file.storageId} (${file.contentType}, ${file.sizeBytes}B, ${file.access}, ${ts})`,
      );
    }
    io.stdout(lines.join("\n"));
    return 0;
  }

  if (sub === "upload") {
    if (!arg1) {
      throw new Error(
        "Usage: andromedus storage upload <filePath> [--content-type <ct>] [--access signed|public|private]",
      );
    }
    const fullPath = isAbsolute(arg1) ? arg1 : resolve(io.cwd, arg1);
    if (!existsSync(fullPath)) {
      throw new Error(`File not found: ${fullPath}`);
    }
    const accessRaw = flagString(flags, "access");
    let access: StorageAccess | undefined;
    if (accessRaw !== undefined) {
      if (accessRaw !== "signed" && accessRaw !== "public" && accessRaw !== "private") {
        throw new Error(
          `Invalid --access value ${JSON.stringify(accessRaw)}. Expected "signed", "public", or "private".`,
        );
      }
      access = accessRaw;
    }
    const contentType = flagString(flags, "content-type") ?? inferContentType(fullPath);
    const file = await uploadStorageFile(server.storage, fullPath, contentType, access, routing);

    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, file }, null, 2));
      return 0;
    }
    const lines = [
      `Uploaded ${file.storageId}`,
      `  Content-Type: ${file.contentType}`,
      `  Size:         ${file.sizeBytes} byte(s)`,
      `  Access:       ${file.access}`,
      /^[a-f0-9]{64}$/i.test(file.sha256) ? `  SHA-256:      ${file.sha256}` : `  ETag:         ${file.sha256}`,
    ];
    io.stdout(lines.join("\n"));
    return 0;
  }

  if (sub === "url") {
    if (!arg1) {
      throw new Error("Usage: andromedus storage url <storageId> [--expires <seconds>]");
    }
    const expiresInSeconds = parsePositiveIntFlag(flags, "expires");
    const result = await server.storage.getUrl(
      arg1,
      expiresInSeconds !== undefined ? { expiresInSeconds } : undefined,
      routing,
    );
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, storageId: arg1, ...result }, null, 2));
      return 0;
    }
    io.stdout(result.url);
    return 0;
  }

  if (sub === "delete") {
    if (!arg1) {
      throw new Error("Usage: andromedus storage delete <storageId>");
    }
    const result = await server.storage.delete(arg1, routing);
    if (asJson) {
      io.stdout(JSON.stringify({ ok: true, storageId: arg1, ...result }, null, 2));
      return 0;
    }
    io.stdout(result.deleted ? `Deleted ${arg1}` : `${arg1} was not found`);
    return 0;
  }

  throw new Error("Unknown storage subcommand. Use: list, upload, url, or delete.");
}

// ---------------------------------------------------------------------------
// Main CLI entry
// ---------------------------------------------------------------------------

async function diagnoseApp(flags: Flags, io: CliIo) {
  const cfg = resolveRuntimeConfig(flags, io);
  const server = requireServerClient(flags, io);
  const edge = <T>(path: string) =>
    callEdge<T>(projectFetch(io.fetch ?? fetch), server.baseUrl, cfg.secretKey!, path);
  const [backend, site, schema, sample] = await Promise.all([
    edge<{
      release: string | null;
      version: string | null;
      previous?: { compatible: boolean };
      handlers: unknown[];
      bindings?: unknown;
    }>("/fn/release"),
    edge<Release>("/hosting/status"),
    server.schema.get(),
    server.fn.logs({ limit: 100 }),
  ]);
  const failures = sample.filter((log) => log.status === "error");
  const findings: string[] = [];
  if (!backend.release) findings.push("missing_backend");
  if (!site.release) findings.push("missing_frontend");
  if (site.backendVersion && site.backendVersion !== backend.version) findings.push("release_mismatch");
  else if (site.release && !site.backendVersion) findings.push("unpaired_frontend");
  if (failures.length) findings.push("recent_failures");
  const actions: Record<string, string> = {
    missing_backend: "Deploy the functions directory.",
    missing_frontend: "Build and deploy the static frontend.",
    release_mismatch: "Inspect both releases before retrying deploy or rollback.",
    unpaired_frontend: "Deploy both components with a compatible CLI to record their pairing.",
    recent_failures: "Inspect the failing trace IDs with the same project scope.",
  };
  const traceIds = failures
    .map((log) => log.traceId)
    .filter(Boolean)
    .slice(0, 10);
  io.stdout(
    JSON.stringify(
      {
        ok: true,
        project: cfg.project,
        environment: flags.environment ?? (flags.preview ? "preview" : "configured"),
        healthy: !findings.length,
        findings,
        next: findings.map((key) => actions[key]),
        backend: {
          version: backend.version,
          release: backend.release,
          handlers: backend.handlers.length,
          bindings: backend.bindings,
          canRollback: backend.previous?.compatible === true,
        },
        frontend: { release: site.release, backendVersion: site.backendVersion, expiresAt: site.expiresAt },
        schemaVersion: schema.version,
        sample: { calls: sample.length, failures: failures.length, traceIds },
      },
      null,
      2,
    ),
  );
  return 0;
}

export async function releaseCommand(sub: string | undefined, flags: Flags, io: CliIo): Promise<number> {
  const server = requireServerClient(flags, io);
  const key = resolveRuntimeConfig(flags, io).secretKey!;
  const edge = <T>(path: string, data?: unknown) =>
    callEdge<T>(projectFetch(io.fetch ?? fetch), server.baseUrl, key, path, data);
  // Inspect the site first so an interrupted activation can be reconciled
  // before reading the backend revision.
  const site = flags.app ? await edge<Release>("/hosting/status") : undefined;
  const current = await edge<{
    release: string | null;
    version: string | null;
    previous?: { release?: string; version: string; compatible: boolean };
  }>("/fn/release");
  const paired = !!site?.backendRelease && site.backendRelease === current.release && site.backendVersion === current.version;
  const legacy = !!site && !site.backendRelease && !site.previousBackendRelease && !flags.unified;
  const canRollback = !!current.previous?.compatible && (!site ||
    (legacy && !!site.previous && site.backendVersion === current.version && site.previousBackendVersion === current.previous.version) ||
    (paired && !!site.previous && !!site.previousBackendRelease &&
      current.previous.release === site.previousBackendRelease && current.previous.version === site.previousBackendVersion));
  if (sub === "inspect") {
    io.stdout(JSON.stringify({ ok: true, backend: current, site, paired: site && paired, canRollback }, null, 2));
    return 0;
  }
  if (sub !== "rollback" || !current.release || flags.confirm !== current.release || !current.previous?.compatible)
    throw new Error("Inspect a compatible previous release and pass --confirm <active backend release id>.");
  if (site && !legacy) {
    if (!canRollback) throw new Error("Frontend and backend releases are not paired. Inspect both releases.");
    const { backend, ...frontend } = await edge<Release & { backend: BackendActivation }>("/hosting/revert", {
      expectedRelease: site.release, expectedBackendRelease: current.release,
    });
    if (frontend.release !== site.previous || !backend?.release || backend.release !== frontend.backendRelease ||
        backend.version !== current.previous.version || frontend.backendVersion !== backend.version)
      throw new Error("Rollback unconfirmed. Run release inspect --app before retrying.");
    io.stdout(JSON.stringify({ ok: true, backend, site: frontend }, null, 2));
    return 0;
  }
  if (flags.unified || !canRollback)
    throw new Error("Frontend and backend versions are not paired. Inspect both releases.");
  const backend = await edge("/fn/rollback", { expectedRelease: current.release });
  const frontend = site
    ? await edge("/hosting/rollback", { expectedRelease: site.release }).catch(() => {
        throw new Error("Backend reverted. Frontend unconfirmed. Run release inspect --app before retrying.");
      })
    : undefined;
  io.stdout(JSON.stringify({ ok: true, backend, site: frontend }, null, 2));
  return 0;
}

export async function runCli(argv: readonly string[], customIo?: Partial<CliIo>): Promise<number> {
  const baseIo: CliIo = {
    stdout: customIo?.stdout ?? ((line) => process.stdout.write(`${line}\n`)),
    stderr: customIo?.stderr ?? ((line) => process.stderr.write(`${line}\n`)),
    cwd: customIo?.cwd ?? process.cwd(),
    env: customIo?.env ?? process.env,
    fetch: customIo?.fetch,
    signal: customIo?.signal,
  };
  const { positionals, flags } = parseArgs(argv);
  const storage = positionals[0] === "inspect" && positionals[1] === "storage";
  const io: CliIo = storage ? baseIo : { ...baseIo, env: resolveEffectiveEnv(baseIo) };
  const asJson = flags.json === true;

  if (flags.version === true) {
    io.stdout(CLI_VERSION);
    return 0;
  }

  const [cmd, sub, arg1, arg2] = positionals;
  if (!cmd || cmd === "help" || flags.help === true) {
    printHelp(io.stdout);
    return 0;
  }

  try {
    for (const key of BOOLEAN_FLAGS) {
      if (typeof flags[key] === "string") throw new Error("--" + key + " takes no value.");
    }
    if (flags.start && cmd !== "create") throw new Error("Use create <name> --start or start.");
    const only = (...keys: string[]) => {
      for (const key of Object.keys(flags)) {
        if (key !== "json" && !keys.includes(key)) throw new Error("Unexpected option --" + key);
      }
    };
    if (cmd === "preview" && flags.public !== undefined && (flags.public !== true || flags.private))
      throw Error("Use preview --public for a shareable link or preview --private for a restricted backend.");
    if (flags.deep && (cmd !== "verify" || !(flags.production || flags.private)))
      throw Error("Use verify --production or --private with --deep.");
    if (flags["allow-diagnostics"] && cmd !== "mcp") throw Error("Use mcp --allow-diagnostics.");
    if (storage) {
      only();
      if (positionals.length !== 2) throw Error("Usage: andromedus inspect storage [--json]");
      const { inspectStorage, describeStorage } = await import("./inspect-storage.js");
      const report = inspectStorage(io.cwd);
      io.stdout(asJson ? JSON.stringify(report) : describeStorage(report));
      return 0;
    }
    if (cmd === "diagnostics") {
      only("production", "private");
      if (sub || !!flags.production === !!flags.private) throw Error("Choose diagnostics --production or --private.");
      return await (await import("./diagnostics.js")).diagnostics(baseIo, flags.private ? "preview" : "production");
    }
    if (cmd === "recovery") {
      const options = new Map([
        ["status", ["hub"]], ["checkpoint", ["hub","confirm"]], ["disable", ["hub","confirm"]],
        ["schedule", ["hours","hub","confirm"]], ["plan", ["at","point","hub"]],
        ["branch", ["at","point","name","hub","confirm"]], ["archive", ["point","name","confirm","hub"]],
        ["restore", ["archive","name","confirm"]],
      ]);
      const keys = sub && options.get(sub);
      if (!keys || arg1 !== undefined) throw Error("Choose one recovery subcommand.");
      only(...keys);
      if (flags.hub !== undefined && (typeof flags.hub !== "string" || !/^[a-zA-Z0-9_-]{1,128}$/.test(flags.hub)))
        throw Error("Choose a valid hub.");
      const server = sub === "restore" ? undefined : requireServerClient(flags, io);
      return await (await import("./recovery.js")).runRecovery(sub, flags, baseIo, server, asJson);
    }
    if (cmd === "migrate") return await (await import("./migrate.js")).runMigration([...argv.slice(1)], baseIo);
    if (flags["allow-production"] && cmd !== "mcp") throw Error("Use mcp --allow-production.");
    if (["launch","login","logout","whoami","link","deploy","releases","costs","rollback"].includes(cmd) ||
        flags.production || flags.private || flags.device || flags["approval-only"] || flags["ttl-hours"] !== undefined) {
      const launch = await import("./launch.js");
      if (launch.handlesLaunch(cmd, flags, baseIo)) return await launch.runLaunch(cmd, positionals.slice(1), flags, baseIo, {
        preflight: async (options, safe) => (await import("./verify.js")).verifyProject(
          "production-check", undefined, safe, options, loadLocalBackendSnapshot,
        ),
        deploy: (options, safe) => deployApp(options, safe, true, false),
        rollback: (options, safe) => releaseCommand("rollback", options, safe),
      });
    }
    if (cmd === "studio") {
      if (sub) throw Error("Usage: andromedus studio [--port <n>] [--json]");
      return await (await import("./studio.js")).runStudio(flags, io, waitForShutdown);
    }
    if (cmd === "handoff") {
      only();
      if (sub) throw Error("Usage: andromedus handoff [--json]");
      return (await import("./project.js")).handoff(io, asJson);
    }
    if (cmd === "templates") {
      if (sub) throw Error("Usage: andromedus templates [--json]");
      only();
      const { templates } = await import("./templates.js");
      io.stdout(asJson ? JSON.stringify({ok:true, templates}) : templates.map(t=>t.id+" · "+t.title+" ("+t.access+")").join("\n"));
      return 0;
    }
    if ((cmd === "init" && flags.detect) || cmd === "add") {
      if (arg1 || (cmd==="init" ? !!sub : !sub)) throw Error("Use init --detect or add <feature>.");
      only(cmd==="init" ? "detect" : "dry-run");
      return (await import("./project.js")).integrate(io, sub, flags);
    }
    if (["inspect","test","verify","production-check","explain"].includes(cmd) || (cmd==="doctor" && flags.local)) {
      if (arg1 || (cmd==="explain" ? !sub : !!sub)) throw Error("Only explain requires a module:function argument.");
      if (cmd==="doctor") only("local","fix");
      else if(cmd==="verify" || cmd==="production-check") only("baseline");
      else only();
      return await (await import("./verify.js")).verifyProject(cmd, sub, io, flags, loadLocalBackendSnapshot);
    }
    if (flags.fix) throw Error("Use doctor --local --fix to regenerate types.");
    if (flags.local) throw Error("Use doctor --local.");
    if (flags["allow-local-calls"] && (cmd!=="mcp" || !flags["allow-local"])) throw Error("Use mcp --allow-local --allow-local-calls.");
    if (cmd === "start" || cmd === "create") {
      const app = cmd === "start" || flags.start === true;
      if ((cmd === "start" && sub) || arg1) throw new Error("Unexpected starter argument.");
      for (const key of Object.keys(flags)) {
        if (key === "json" || (cmd === "create" && ["auth", "start", "template", "access"].includes(key))) continue;
        if (!app || !["port", "frontend-port"].includes(key)) throw new Error("Unknown starter option --" + key);
        const port = flagString(flags, key);
        if (!port || !/^\d+$/.test(port) || Number(port) > 65535) throw new Error("Invalid --" + key);
      }
      let cwd = io.cwd;
      if (cmd === "create") {
        const { templateFor, addTemplate } = await import("./templates.js");
        const template = templateFor(flags.template);
        const access = starterAccess(flags.access);
        if (template && access && access !== template.access) throw Error("This template requires --access " + template.access);
        cwd = createApp(io.cwd, sub ?? "", CLI_VERSION, flags.auth === undefined ? undefined : starterAuth(flags.auth), access ?? template?.access, template);
        if (template) addTemplate(cwd, template);
      }
      if (!app) {
        io.stdout(asJson ? JSON.stringify({ok: true, dir: cwd}) :
          "Created " + cwd + "\nRun locally: cd " + sub + " && bun install && bun run dev");
        return 0;
      }
      const { installStarter, checkStarter } = await import("./local-app.js");
      if (cmd === "create") await installStarter(cwd, io.signal);
      checkStarter(cwd);
      if (flags.port !== undefined) flags["strict-port"] = true;
      return await runLocalDevCommand(flags, { ...io, cwd }, asJson, true);
    }
    if (flags.environment !== undefined) {
      const name=flagString(flags,"environment");
      if (!["deploy","env","release","doctor","trace"].includes(cmd) || (name!=="dev" && name!=="prod") ||
          ["claimed","preview","url","project","secret-key","secret","publishable-key"].some(k=>flags[k]!==undefined))
        throw new Error("Use --environment dev|prod alone with deploy, env, release, doctor or trace.");
      if (cmd !== "env") {
        const prefix="ANDROMEDUS_"+name.toUpperCase()+"_";
        const get=(suffix:string)=>envString(baseIo.env,prefix+suffix);
        const project=get("PROJECT"), secret=get("SECRET_KEY"), pk=get("PUBLISHABLE_KEY");
        if (!project || !secret || !pk || !/^[a-z0-9-]{1,63}$/.test(project))
          throw new Error("Set "+prefix+"PROJECT, "+prefix+"SECRET_KEY and "+prefix+"PUBLISHABLE_KEY in your shell.");
        Object.assign(flags,{project,"secret-key":secret,"publishable-key":pk,url:get("URL") ?? DEFAULT_EDGE_URL});
      }
    }
    if (cmd === "deploy") {
      if (hostingEnabled(loadConfigFile(io.cwd)?.config ?? {}) && !flags.backend && !flags["dry-run"]) flags.app=true;
      if (flags.app && flags.backend) throw new Error("Choose --app or --backend.");
      const accepted = new Set(["app", "no-env", "dir", "backend", "environment", "preview", "claimed", "dry-run", "allow-breaking", "expected-version",
        "url", "project", "secret-key", "publishable-key", "secret", "json", "out", "no-spa", "control-url"]);
      for (const key of Object.keys(flags)) {
        if (!accepted.has(key)) throw new Error("Unknown deploy flag --" + key);
      }
      for (const key of ["url", "dir", "project", "secret-key", "publishable-key", "secret", "expected-version", "control-url"]) {
        if (flags[key] !== undefined && !flagString(flags,key)) throw new Error("--" + key + " requires a value.");
      }
      if ((flags.out || flags["no-spa"]) && !flags.app) throw new Error("Use deploy --app for frontend options.");
    }
    if (cmd === "deploy" && sub) throw new Error("Unexpected deploy argument. Use --preview <branch> or --claimed <branch>.");
    if (flags.preview !== undefined && !flagString(flags, "preview")) throw new Error("--preview requires a branch name.");
    for (const opt of ["from", "branch", "seed", "out"]) {
      if (flags[opt] !== undefined && !flagString(flags, opt)) throw new Error("--" + opt + " requires a value.");
    }
    for (const opt of ["preview", "branch", "claimed", "from", "seed"]) {
      if (typeof flags[opt] === "string") flags[opt] = String(flags[opt]).trim();
    }
    if (flags.preview) checkPreviewBranch(io.cwd, String(flags.preview));
    if (cmd === "dev" && flags.cloud && flags.preview) throw new Error("Use preview --branch to provision an isolated app.");
    if (flags.share && cmd !== "dev") throw new Error("Use dev --share to watch an app.");
    if (flags.branch && !(cmd === "preview" && !sub) && !(cmd === "dev" && flags.share)) {
      throw new Error("Use preview --branch <name> or pass the branch name after the preview subcommand.");
    }
    if (flags.preview && cmd === "preview") throw new Error("Use --branch to name a preview.");
    if (flags.preview && !["deploy", "dev", "env", "export", "claim"].includes(cmd)) {
      const preview = requirePreview(io.cwd, String(flags.preview), flags);
      const t = previewTarget(preview);
      Object.assign(flags, { url: t.url, project: t.project, "secret-key": t.secretKey, "publishable-key": t.publishableKey, secret:preview.credentials.signingSecret });
      io.fetch = projectFetch(io.fetch ?? fetch, preview.project.id);
    }
    if (flags.claimed !== undefined) {
      if (!((cmd === "deploy" && flags.app === true) || ["doctor","release","trace"].includes(cmd)) || flags.preview || !flagString(flags, "claimed")) throw new Error("Use deploy --app --claimed <branch>.");
      const record = requirePreview(io.cwd, String(flags.claimed), flags, true);
      // A saved sandbox proves neither identity nor permission to publish. Accept
      // only an independently issued server credential from the caller's process.
      const ownerKey = envString(baseIo.env, "ANDROMEDUS_CLAIMED_KEY");
      if (!ownerKey || [record.credentials.secretKey, record.credentials.signingSecret, record.credentials.publishableKey, record.claim.token].includes(ownerKey)) {
        throw new Error("Create a new Server key under API Keys in the project console and set ANDROMEDUS_CLAIMED_KEY in your shell or CI secret store.");
      }
      const target = previewTarget(record);
      const control = (envString(baseIo.env, "ANDROMEDUS_CONTROL_URL") ?? DEFAULT_CONTROL_URL).replace(/\/+$/, "");
      const edge = (envString(baseIo.env, "ANDROMEDUS_CLAIMED_EDGE_URL") ?? DEFAULT_EDGE_URL).replace(/\/+$/, "");
      if (record.controlUrl !== control || target.url !== edge || !/^[a-z0-9-]{1,63}$/.test(target.project)) {
        throw new Error("Saved preview differs from the trusted deployment hosts. For self-hosted projects, set ANDROMEDUS_CONTROL_URL and ANDROMEDUS_CLAIMED_EDGE_URL in your shell.");
      }
      const res = await (io.fetch ?? fetch)(control + "/api/live/claim/" + encodeURIComponent(record.claim.token), {
        redirect:"error", signal:AbortSignal.timeout(15000),
      });
      const info = await safeParseJsonResponse<ClaimStatusResponse>(res);
      if (!res.ok || info?.status !== "claimed" || info.project?.slug !== target.project) {
        throw new Error("This project has not been claimed. Check claim --preview first.");
      }
      if (info.disconnectPending) {
        throw new Error("Project paused. Open the claim link as the owner and retry closing sandbox sessions.");
      }
      Object.assign(flags, { url: edge, project:target.project, "secret-key":ownerKey, "publishable-key":target.publishableKey });
    }
    if (cmd === "mcp") return (await import("./mcp.js")).runMcp(io, runCli, flags["allow-build"] === true, flags["allow-local"] === true, flags["allow-local-calls"] === true, flags["allow-production"] === true, flags["allow-diagnostics"] === true);
    if (cmd === "doctor") return await diagnoseApp(flags, io);
    if (cmd === "release") return await releaseCommand(sub, flags, io);
    if (cmd === "trace") {
      let id = sub;
      if (flags["last-failure"]) {
        if (sub) throw Error("Choose an ID or --last-failure.");
        const failed = await requireServerClient(flags, io).fn.logs({ status:"error", limit:100 });
        const traceId = failed.filter(isLogEntryError).sort((a,b)=>b.ts-a.ts).find(e=>e.traceId)?.traceId;
        id = typeof traceId === "string" ? traceId : undefined;
        if (!id) throw Error("No recent failure with a trace ID.");
      }
      if (!id || !/^[\w-]{1,128}$/.test(id)) throw new Error("Usage: andromedus trace <id>");
      const linked = flags.linked === true;
      const sample = await requireServerClient(flags, io).fn.logs({ traceId: id, linked });
      const logs = linked ? sample : sample.filter(entry => entry.traceId === id);
      io.stdout(JSON.stringify({ok:true, logs}, null, 2));
      return 0;
    }
    if (cmd === "introspect" || (cmd === "connect" && sub === "postgres")) {
      return await (await import("./introspect.js")).runIntrospect(flags, io, asJson);
    }
    if (cmd === "postgres") {
      return await (await import("./postgres-cli.js")).runPostgresCommand(sub, flags, io, asJson, {
        server: () => requireServerClient(flags, io),
        waitForShutdown,
      });
    }
    if (cmd === "dev" && flags.share) {
      if (flags.from || flags.seed) throw new Error("Initialize with preview --from or --seed before watching.");
      if (flags.preview || flags.cloud) throw new Error("Use dev --share --branch <name> for a live app.");
      return await watchPreview(flags, io, asJson);
    }
    if (cmd === "dev") {
      if (flags.cloud === true) {
        return await runCloudDevCommand(flags, io, asJson);
      }
      return await runLocalDevCommand(flags, io, asJson);
    }

    if (cmd === "claim") {
      return await runClaimCommand(sub, flags, io, asJson);
    }

    if (cmd === "console") {
      io.stdout(CONSOLE_URL);
      return 0;
    }

    if (cmd === "codegen") {
      return await runCodegenCommand(flags, io, asJson);
    }

    if (cmd === "fn") {
      return await runFnCommand(sub, arg1, arg2, flags, io, asJson);
    }

    if (cmd === "schema") {
      return await runSchemaCommand(sub, flags, io, asJson);
    }

    if (cmd === "logs") {
      return await runLogsCommand(flags, io, asJson);
    }

    if (cmd === "env") {
      return await runEnvCommand(sub, arg1, arg2, flags, io, asJson);
    }

    if (cmd === "export") {
      return await runExportCommand(flags, io, asJson);
    }

    if (cmd === "preview") {
      return await runPreviewCommand(sub, arg1, flags, io, asJson);
    }

    if (cmd === "deploy") {
      if (flags.branch || flags.from || flags.seed) throw new Error("Use preview --branch for isolated applications.");
      if (flags.app && !flags["dry-run"]) return await deployApp(flags, io, asJson, false);
      return await runDeployCommand(flags, io, asJson);
    }

    if (cmd === "cdc") {
      return await runCdcCommand(sub, flags, io, asJson);
    }

    if (cmd === "snapshot") {
      return await runSnapshotCommand(sub, arg1, flags, io, asJson);
    }

    if (cmd === "storage") {
      return await runStorageCommand(sub, arg1, flags, io, asJson);
    }

    if (cmd === "init") {
      const targetPath = resolve(io.cwd, "andromedus.json");
      const force = flags.force === true;
      if (existsSync(targetPath) && !force) {
        throw new Error("andromedus.json already exists. Pass --force to overwrite.");
      }
      const cfg = resolveRuntimeConfig(flags, io);
      const dirFlag = flagString(flags, "dir");
      const withBackend = flags.backend === true;

      const nextConfig: AndromedusConfigFile = {
        url: cfg.url,
        project: flagString(flags, "project") ?? cfg.project ?? "my-app",
        ...(withBackend && dirFlag && dirFlag !== DEFAULT_FUNCTIONS_DIR ? { functionsDir: dirFlag } : {}),
      };
      writeFileSync(targetPath, `${JSON.stringify(nextConfig, null, 2)}\n`, "utf8");

      const backendResult = withBackend
        ? scaffoldBackendProject(io.cwd, { dir: dirFlag, force })
        : null;

      if (asJson) {
        io.stdout(
          JSON.stringify(
            {
              ok: true,
              path: targetPath,
              config: nextConfig,
              ...(backendResult ? { backend: backendResult } : {}),
            },
            null,
            2,
          ),
        );
      } else {
        io.stdout(`Created ${targetPath}`);
        if (backendResult) {
          io.stdout(`Scaffolded backend in ${backendResult.functionsDir}:`);
          for (const f of backendResult.createdFiles) {
            io.stdout(`  + ${f}`);
          }
          for (const f of backendResult.skippedFiles) {
            io.stdout(`  · ${f} (kept existing)`);
          }
        }
        io.stdout("");
        io.stdout("Next steps:");
        io.stdout("  • Local dev (no account):  bunx andromedus dev");
        io.stdout("  • Cloud sandbox (no acct): bunx andromedus dev --cloud");
        io.stdout(`  • Or manage keys at:       ${CONSOLE_URL}`);
        io.stdout("  • Install the SDK:         bun add andromedus");
      }
      return 0;
    }

    if (cmd === "status") {
      const cfg = resolveRuntimeConfig(flags, io);
      const detectedFnDir = resolveFunctionsDir(io.cwd, cfg.functionsDir);
      const summary = {
        url: cfg.url,
        project: cfg.project ?? null,
        configFile: cfg.configPath,
        functionsDir: detectedFnDir,
        hasPublishableKey: Boolean(cfg.publishableKey),
        hasSecretKey: Boolean(cfg.secretKey),
        hasJwtSecret: Boolean(cfg.jwtSecret),
        consoleUrl: CONSOLE_URL,
      };
      if (asJson) {
        io.stdout(JSON.stringify(summary, null, 2));
      } else {
        io.stdout(`Edge URL:        ${summary.url}`);
        io.stdout(`Project:         ${summary.project ?? "(not set)"}`);
        io.stdout(`Config file:     ${summary.configFile ?? "(none)"}`);
        io.stdout(`Publishable key: ${summary.hasPublishableKey ? "configured" : "not set"}`);
        io.stdout(`Secret key:      ${summary.hasSecretKey ? "configured" : "not set"}`);
        io.stdout(`JWT secret:      ${summary.hasJwtSecret ? "configured" : "not set"}`);
        io.stdout(`Console:         ${summary.consoleUrl}`);
        if (summary.functionsDir) {
          io.stdout(`Functions dir:   ${summary.functionsDir}`);
        }
      }
      return 0;
    }

    if (cmd === "health") {
      const cfg = resolveRuntimeConfig(flags, io);
      const fetchFn = io.fetch ?? globalThis.fetch;
      const started = Date.now();
      const res = await fetchFn(`${cfg.url}/healthz`);
      const latencyMs = Date.now() - started;
      const text = await res.text();
      let body: unknown = text;
      try {
        body = JSON.parse(text);
      } catch {
        // plain text response
      }
      if (asJson) {
        io.stdout(JSON.stringify({ ok: res.ok, status: res.status, latencyMs, url: cfg.url, body }, null, 2));
      } else {
        io.stdout(`${res.ok ? "OK" : "ERROR"} ${res.status} · ${cfg.url}/healthz (${latencyMs}ms)`);
      }
      return res.ok ? 0 : 1;
    }

    if (cmd === "token") {
      if (sub !== "mint") {
        throw new Error("Unknown token subcommand. Use: andromedus token mint --user <id>");
      }
      const userId = flagString(flags, "user");
      if (!userId) {
        throw new Error("Missing --user <id>.");
      }
      const secret = resolveRuntimeConfig(flags, io).jwtSecret;
      if (!secret) {
        throw new Error("Missing signing secret. Pass --secret <key> or set ANDROMEDUS_JWT_SECRET.");
      }
      const ttlRaw = flagString(flags, "ttl");
      const expiresInSeconds = ttlRaw ? Number(ttlRaw) : 3600;
      const token = await createClientToken({
        secret,
        user: {
          id: userId,
          email: flagString(flags, "email"),
          name: flagString(flags, "name"),
        },
        issuer: flagString(flags, "issuer"),
        audience: flagString(flags, "audience"),
        expiresInSeconds,
      });
      if (asJson) {
        io.stdout(JSON.stringify({ token, userId, expiresInSeconds }, null, 2));
      } else {
        io.stdout(token);
      }
      return 0;
    }

    if (cmd === "publish") {
      const topic = sub;
      if (!topic) {
        throw new Error("Usage: andromedus publish <topic> --event <name> [--payload <json>]");
      }
      const event = flagString(flags, "event");
      if (!event) {
        throw new Error("Missing --event <name>.");
      }
      const payloadRaw = flagString(flags, "payload");
      const payload = payloadRaw ? parseJsonArg(payloadRaw, "--payload") : {};
      const shardKey = flagString(flags, "shard");
      const server = requireServerClient(flags, io);
      const result = await server.publish(topic, { event, payload }, shardKey ? { shardKey } : undefined);
      io.stdout(JSON.stringify(result, null, 2));
      return 0;
    }

    if (cmd === "state") {
      const server = requireServerClient(flags, io);
      const shardKey = flagString(flags, "shard");
      const routing = shardKey ? { shardKey } : undefined;
      if (sub === "get") {
        if (!arg1) throw new Error("Usage: andromedus state get <key>");
        const entry = await server.state.get(arg1, routing);
        io.stdout(JSON.stringify(entry, null, 2));
        return 0;
      }
      if (sub === "set") {
        if (!arg1 || arg2 === undefined) throw new Error("Usage: andromedus state set <key> <json>");
        const ttlMsRaw = flagString(flags, "ttl-ms");
        const ttlMs = ttlMsRaw ? Number(ttlMsRaw) : undefined;
        const entry = await server.state.set(arg1, parseJsonArg(arg2, "<json>"), {
          ...(routing ?? {}),
          ...(ttlMs !== undefined ? { ttlMs } : {}),
        });
        io.stdout(JSON.stringify(entry, null, 2));
        return 0;
      }
      if (sub === "incr") {
        if (!arg1) throw new Error("Usage: andromedus state incr <key> [delta] [--by <n>] [--shard <key>]");
        const hasByFlag = flags.by !== undefined;
        const hasPositional = arg2 !== undefined;
        if (hasByFlag && hasPositional) {
          throw new Error(
            "Cannot specify both a positional delta and --by. Usage: andromedus state incr <key> [delta] [--by <n>] [--shard <key>]",
          );
        }
        let delta = 1;
        if (hasByFlag) {
          if (typeof flags.by !== "string" || !flags.by.trim()) {
            throw new Error("Invalid increment delta for --by: expected a finite number.");
          }
          delta = Number(flags.by.trim());
          if (!Number.isFinite(delta)) {
            throw new Error(`Invalid increment delta ${JSON.stringify(flags.by)}: expected a finite number.`);
          }
        } else if (hasPositional) {
          if (!arg2.trim()) {
            throw new Error(`Invalid increment delta ${JSON.stringify(arg2)}: expected a finite number.`);
          }
          delta = Number(arg2.trim());
          if (!Number.isFinite(delta)) {
            throw new Error(`Invalid increment delta ${JSON.stringify(arg2)}: expected a finite number.`);
          }
        }
        const entry = await server.state.increment(arg1, delta, routing);
        io.stdout(JSON.stringify(entry, null, 2));
        return 0;
      }
      if (sub === "delete") {
        if (!arg1) throw new Error("Usage: andromedus state delete <key>");
        const result = await server.state.delete(arg1, routing);
        io.stdout(JSON.stringify(result, null, 2));
        return 0;
      }
      throw new Error("Unknown state subcommand. Use: get, set, incr, or delete.");
    }

    if (cmd === "queues") {
      const server = requireServerClient(flags, io);
      const shardKey = flagString(flags, "shard");
      const routing = shardKey ? { shardKey } : undefined;
      if (sub === "send") {
        if (!arg1) throw new Error("Usage: andromedus queues send <queue> --payload <json>");
        const payloadRaw = flagString(flags, "payload");
        const payload = payloadRaw ? parseJsonArg(payloadRaw, "--payload") : {};
        const delayRaw = flagString(flags, "delay");
        const delaySeconds = delayRaw ? Number(delayRaw) : undefined;
        const res = await server.queues.send(arg1, payload, {
          ...(routing ?? {}),
          ...(delaySeconds !== undefined ? { delaySeconds } : {}),
        });
        io.stdout(JSON.stringify(res, null, 2));
        return 0;
      }
      if (sub === "dlq") {
        if (!arg1) throw new Error("Usage: andromedus queues dlq <queue>");
        const res = await server.queues.listDeadLetters(arg1, routing);
        io.stdout(JSON.stringify(res, null, 2));
        return 0;
      }
      throw new Error("Unknown queues subcommand. Use: send or dlq.");
    }

    throw new Error(`Unknown command "${cmd}". Run \`andromedus --help\` for usage.`);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    if (asJson) {
      const code = /claim|preview identity/i.test(message)
        ? "check_claim"
        : /failed \(409\)|conflict|unconfirmed|release changed/i.test(message)
          ? "inspect_release"
          : /key|credential|set ANDROMEDUS/i.test(message)
            ? "check_credentials"
            : /failed \(429\)/.test(message)
              ? "rate_limited"
              : "command_failed";
      io.stdout(JSON.stringify({ ok: false, code, message }));
    } else io.stderr("Error: " + message);
    return 1;
  }
}

function isDirectCliExecution(): boolean {
  if (typeof process === "undefined" || !process.argv[1]) return false;
  try {
    return realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url));
  } catch {
    return resolve(process.argv[1]) === fileURLToPath(import.meta.url);
  }
}

// ESM loaders retain every imported URL for the life of the process. Bound
// that lifetime for the CLI only. Embedded servers keep their own lifecycle.
let recycle: AbortController | undefined;
let restartPort: string | undefined;
let builds = 0;
function countBuild() {
  if (++builds >= 50) recycle?.abort();
}

async function runDevSupervisor(argv: string[]) {
  let stopping = false;
  let child: ReturnType<typeof fork> | undefined;
  const shutdown = () => { stopping = true; child?.kill("SIGTERM"); };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
  try {
    let port = "";
    while (!stopping) {
      const worker = child = fork(fileURLToPath(import.meta.url), argv, {
        env: { ...process.env, ANDROMEDUS_DEV_CHILD: "1", ANDROMEDUS_RESTART_PORT: port },
        stdio: ["inherit", "inherit", "inherit", "ipc"],
      });
      let restart = false;
      worker.on("message", message => {
        if (typeof message !== "string" || !message.startsWith("recycle:")) return;
        port = message.slice("recycle:".length);
        restart = true;
      });
      const code = await new Promise<number | null>((resolve, reject) => {
        worker.once("error", reject);
        worker.once("exit", resolve);
      });
      child = undefined;
      if (!restart || code !== 0) return stopping ? 0 : code ?? 1;
    }
    return 0;
  } finally {
    process.off("SIGINT", shutdown);
    process.off("SIGTERM", shutdown);
  }
}

async function main(argv: string[]) {
  const { positionals, flags } = parseArgs(argv);
  if (positionals[0] !== "dev" || flags.once || flags.cloud || flags["no-watch"] || flags.db === ":memory:") {
    return runCli(argv);
  }
  if (!process.send || process.env.ANDROMEDUS_DEV_CHILD !== "1") return runDevSupervisor(argv);
  restartPort = process.env.ANDROMEDUS_RESTART_PORT || undefined;
  delete process.env.ANDROMEDUS_DEV_CHILD;
  delete process.env.ANDROMEDUS_RESTART_PORT;
  recycle = new AbortController();
  const disconnected = () => recycle?.abort();
  process.once("disconnect", disconnected);
  const code = await runCli(argv, {signal: recycle.signal});
  process.off("disconnect", disconnected);
  if (code === 0 && recycle.signal.aborted && process.connected) process.send("recycle:" + (restartPort ?? ""));
  process.disconnect?.();
  return code;
}

if (isDirectCliExecution()) {
  main(process.argv.slice(2)).then(code => { process.exitCode = code; });
}
