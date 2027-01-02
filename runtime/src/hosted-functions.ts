import { SessionMemory } from "./session-memory";
import { SessionBatches } from "./session-batches";
import { grantSessionKey, sessionAdmitted, sessionPolicyGuard, verifySessionKeys, type SessionAdmission } from "./session-grants";
import { workerModules } from "./compute-wasm";
import { HostedCompute } from "./compute";
import type { CapabilityRequest } from "./capabilities";
import { serializeCachePrincipal, sha256Hex } from "./auth";
import { InvocationSlots } from "./invocation-slots";
import {
  FunctionDatabase,
  ReadCache,
  validateInsertDoc,
  validatePatchDoc,
  type SearchOperations,
} from "./function-db";
import type { LiveSql } from "./hub-core";
import { matchesReadDependency, type IndexRangeOp, type ReadDependency, type RowChange } from "./reactivity";
import type { SchemaColumnSpec, SchemaSnapshot, SchemaTableSpec } from "./schema-sql";
import { LiveError, type LiveErrorCode, type LiveHubRuntimeContext, type LiveUser } from "./types";

const sharedEncoder = new TextEncoder();
const RECENT_CHANGES_LIMIT = 512;
const MUTATION_MAX_ATTEMPTS = 12;
const MAX_STORAGE_CALLS = 8;
const DEFAULT_MAX_ATTEMPTS = 4;
const MAX_FAST_COLLECT_ROWS = 16384;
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

// ---------------------------------------------------------------------------
// FastPlan contract (emitted by sdk/src/bundle.ts `plans()` entrypoint)
// ---------------------------------------------------------------------------

type FastArgType = "string" | "number" | "integer" | "boolean" | "id";
interface FastArgSpec {
  type: FastArgType;
  optional?: boolean;
}
type FastGuard =
  | {
      kind: "argEq";
      arg: string;
      literal: string | number | boolean;
      errorKind: "error" | "appError";
      errorMessage?: string;
      errorCode?: string;
    }
  | {
      kind: "argEqEnv";
      arg: string;
      envKey: string;
      errorKind: "error" | "appError";
      errorMessage?: string;
      errorCode?: string;
    };
type FastValueRef =
  | { kind: "arg"; name: string; defaultValue?: string | number | boolean | null }
  | { kind: "literal"; value: string | number | boolean | null }
  | { kind: "id" };
interface FastIndexClause {
  op: "eq" | "gt" | "gte" | "lt" | "lte";
  field: string;
  value: FastValueRef;
}
export interface FastProjectionField {
  outKey: string;
  sourceField: string;
}
export interface FastQueryDeltaSpec {
  table: string;
  index?: string;
  clauses: IndexRangeOp[];
  order?: { field: string; dir: "asc" | "desc" };
  orderDirection: "asc" | "desc";
  orderField?: string;
  terminal: "take" | "first" | "collect" | "count" | "unique";
  limit?: number;
  projection?: string[];
  projectionFields?: FastProjectionField[];
  columns?: SchemaColumnSpec[];
  eligible: boolean;
}
interface FastQueryPlan {
  kind: "query";
  args: Record<string, FastArgSpec>;
  guards?: FastGuard[];
  table: string;
  index?: string;
  clauses?: FastIndexClause[];
  where?: Record<string, FastValueRef>;
  order?: "asc" | "desc";
  orderField?: string;
  terminal: "take" | "first" | "collect" | "count" | "unique";
  limit?: FastValueRef;
  projection?: FastProjectionField[];
  countFromCollect?: boolean;
  fieldExtract?: {
    field: string;
    defaultValue: string | number | boolean | null;
    mode?: "nullish" | "rowExists";
  };
}
interface FastInsertPlan {
  kind: "mutation";
  op: "insert";
  args: Record<string, FastArgSpec>;
  guards?: FastGuard[];
  table: string;
  fields: Record<string, FastValueRef>;
  returnValue: FastValueRef | { kind: "object"; fields: Record<string, FastValueRef> };
}
type FastPatchFieldOp =
  | { kind: "set"; value: FastValueRef }
  | { kind: "add"; field: string; delta: FastValueRef };
type FastRmwReturn =
  | FastValueRef
  | { kind: "rowField"; field: string }
  | { kind: "preRowField"; field: string }
  | {
      kind: "object";
      fields: Record<string, FastValueRef | { kind: "rowField"; field: string } | { kind: "preRowField"; field: string }>;
    };
interface FastRmwPatchPlan {
  kind: "mutation";
  op: "rmw_patch";
  args: Record<string, FastArgSpec>;
  guards?: FastGuard[];
  table: string;
  lookup:
    | { kind: "get"; id: FastValueRef }
    | { kind: "indexFirst"; index?: string; clauses?: FastIndexClause[]; where?: Record<string, FastValueRef> };
  onMissing:
    | { kind: "throw"; errorKind: "error" | "appError"; errorMessage?: string; errorCode?: string }
    | { kind: "returnNull" }
    | { kind: "insert"; fields: Record<string, FastValueRef>; returnValue: FastValueRef };
  patches: Record<string, FastPatchFieldOp>;
  returnValue: FastRmwReturn;
}
type FastPlan = FastQueryPlan | FastInsertPlan | FastRmwPatchPlan;

// ---------------------------------------------------------------------------
// Deadlock-free FIFO per-key lock manager for contended mutation retries
// ---------------------------------------------------------------------------

export function extractLockKeys(deps: readonly ReadDependency[], fallbackTables?: ReadonlySet<string>): string[] {
  const keys = new Set<string>();
  if (deps.length === 0 && fallbackTables && fallbackTables.size > 0) {
    for (const t of fallbackTables) keys.add(`T:${t}`);
    return [...keys].sort();
  }
  for (let i = 0; i < deps.length; i++) {
    const dep = deps[i]!;
    if (dep.kind === "point") {
      keys.add(`P:${dep.table}\0${dep.id}`);
    } else if (dep.kind === "scan") {
      const eqClause = dep.clauses?.find(
        (c) =>
          c.op === "eq" &&
          (typeof c.value === "string" || typeof c.value === "number" || typeof c.value === "boolean"),
      );
      if (eqClause) {
        keys.add(`E:${dep.table}\0${eqClause.field}\0${String(eqClause.value)}`);
      } else {
        keys.add(`T:${dep.table}`);
      }
    } else if (dep.kind === "raw") {
      for (let j = 0; j < dep.tables.length; j++) {
        keys.add(`T:${dep.tables[j]!}`);
      }
    }
  }
  return [...keys].sort();
}

export class KeyLockManager {
  private readonly tails = new Map<string, Promise<void>>();

  async acquire(sortedKeys: readonly string[]): Promise<() => void> {
    if (sortedKeys.length === 0) return () => {};
    const releases: Array<() => void> = [];
    try {
      for (let i = 0; i < sortedKeys.length; i++) {
        const key = sortedKeys[i]!;
        const prev = this.tails.get(key);
        let releaseThis!: () => void;
        const next = new Promise<void>((resolve) => {
          releaseThis = resolve;
        });
        const tail = prev ? prev.then(() => next) : next;
        this.tails.set(key, tail);
        releases.push(() => {
          if (this.tails.get(key) === tail) {
            this.tails.delete(key);
          }
          releaseThis();
        });
        if (prev) {
          await prev;
        }
      }
    } catch (err) {
      for (let i = releases.length - 1; i >= 0; i--) {
        releases[i]!();
      }
      throw err;
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      for (let i = releases.length - 1; i >= 0; i--) {
        releases[i]!();
      }
    };
  }
}

// ---------------------------------------------------------------------------
// Structured AppError secret scrubbing & bounding
// ---------------------------------------------------------------------------

function extractSecretValues(env: Record<string, string>): string[] {
  const vals: string[] = [];
  for (const val of Object.values(env)) {
    if (typeof val === "string" && val.length >= 4) {
      vals.push(val);
    }
  }
  if (vals.length > 1) vals.sort((a, b) => b.length - a.length);
  return vals;
}

function scrubString(text: string, secrets: readonly string[]): string {
  let out = text;
  for (let i = 0; i < secrets.length; i++) {
    const s = secrets[i]!;
    if (out.includes(s)) out = out.split(s).join("[REDACTED]");
  }
  return out;
}

function scrubUnknown(value: unknown, secrets: readonly string[], depth = 0): unknown {
  if (depth > 16) return "[max depth]";
  if (typeof value === "string") return scrubString(value, secrets);
  if (value === null || typeof value !== "object") return value;
  if (Array.isArray(value)) {
    return value.map((item) => scrubUnknown(item, secrets, depth + 1));
  }
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    out[scrubString(k, secrets)] = scrubUnknown(v, secrets, depth + 1);
  }
  return out;
}

function toAppLiveError(
  raw: { message?: unknown; code?: unknown; data?: unknown },
  env: Record<string, string>,
): LiveError {
  const secrets = extractSecretValues(env);
  const rawMsg = typeof raw.message === "string" && raw.message.length > 0 ? raw.message : "Application error";
  const scrubbedMsg = scrubString(rawMsg, secrets).slice(0, APP_ERROR_MAX_MESSAGE);
  const code: LiveErrorCode =
    typeof raw.code === "string" && APP_ERROR_CODES.has(raw.code as LiveErrorCode)
      ? (raw.code as LiveErrorCode)
      : "invalid";
  let details: Record<string, unknown> | undefined;
  if (raw.data !== undefined) {
    try {
      const scrubbedData = scrubUnknown(raw.data, secrets);
      const serialized = JSON.stringify(scrubbedData);
      if (serialized !== undefined && sharedEncoder.encode(serialized).byteLength <= APP_ERROR_MAX_DATA_BYTES) {
        details = { data: scrubbedData };
      }
    } catch {
      // Drop unserializable data cleanly
    }
  }
  return new LiveError(code, scrubbedMsg, undefined, details);
}

function isBrandAppError(err: unknown): err is { __andromedusAppError: true; message?: unknown; code?: unknown; data?: unknown } {
  return (
    typeof err === "object" &&
    err !== null &&
    (err as { __andromedusAppError?: unknown }).__andromedusAppError === true
  );
}

interface QueryCacheEntry {
  value: unknown;
  valueJson: string;
  tables: string[];
  tablesJson: string;
  dependencies: ReadDependency[];
  deltaSpec?: FastQueryDeltaSpec;
  principalIndependent?: boolean;
  size: number;
  indexedKeys: string[];
}

interface InFlightQuery {
  revision: number;
  generation: number;
  invalidated: boolean;
  dependencies?: ReadDependency[];
  promise: Promise<QueryCacheEntry | null>;
}

/**
 * Bounded, per-principal, predicate-tracked query result cache.
 * Keys include release, path, serialized args, server flag, and full user principal.
 * Invalidated synchronously at commit time via exact ReadDependency matching.
 */
class QueryResultCache {
  private readonly items = new Map<string, QueryCacheEntry>();
  private readonly eqIndex = new Map<string, Set<string>>();
  private readonly tableWide = new Map<string, Set<string>>();
  private size = 0;

  clear() {
    this.items.clear();
    this.eqIndex.clear();
    this.tableWide.clear();
    this.size = 0;
  }

  get(key: string): QueryCacheEntry | undefined {
    const entry = this.items.get(key);
    if (entry) {
      // LRU touch
      this.items.delete(key);
      this.items.set(key, entry);
    }
    return entry;
  }

  private removeKey(key: string, entry: QueryCacheEntry) {
    this.items.delete(key);
    this.size -= entry.size;
    for (let i = 0; i < entry.indexedKeys.length; i++) {
      const ik = entry.indexedKeys[i]!;
      const bucket = ik.startsWith("E:") ? this.eqIndex.get(ik.slice(2)) : this.tableWide.get(ik.slice(2));
      if (bucket) {
        bucket.delete(key);
        if (bucket.size === 0) {
          if (ik.startsWith("E:")) this.eqIndex.delete(ik.slice(2));
          else this.tableWide.delete(ik.slice(2));
        }
      }
    }
  }

  put(
    key: string,
    value: unknown,
    valueJson: string,
    tables: string[],
    dependencies: ReadDependency[],
    deltaSpec?: FastQueryDeltaSpec,
    principalIndependent?: boolean,
  ): QueryCacheEntry {
    const tablesJson = JSON.stringify(tables);
    const size = key.length + valueJson.length + tablesJson.length;
    const entry: QueryCacheEntry = {
      value,
      valueJson,
      tables,
      tablesJson,
      dependencies,
      ...(deltaSpec ? { deltaSpec } : {}),
      ...(principalIndependent ? { principalIndependent: true } : {}),
      size,
      indexedKeys: [],
    };
    if (size > 128 * 1024) return entry;
    const existing = this.items.get(key);
    if (existing) this.removeKey(key, existing);
    while (this.items.size > 0 && (this.size + size > 4 * 1024 * 1024 || this.items.size >= 1024)) {
      const oldestKey = this.items.keys().next().value;
      if (oldestKey === undefined) break;
      const oldest = this.items.get(oldestKey);
      if (oldest) this.removeKey(oldestKey, oldest);
      else this.items.delete(oldestKey);
    }
    this.items.set(key, entry);
    this.size += size;
    for (let i = 0; i < dependencies.length; i++) {
      const dep = dependencies[i]!;
      if (dep.kind === "point") {
        const idxKey = `${dep.table}\0_id\0${dep.id}`;
        let set = this.eqIndex.get(idxKey);
        if (!set) this.eqIndex.set(idxKey, (set = new Set()));
        set.add(key);
        entry.indexedKeys.push("E:" + idxKey);
      } else if (dep.kind === "scan") {
        const eqClause = dep.clauses?.find(
          (c) => c.op === "eq" && (typeof c.value === "string" || typeof c.value === "number" || typeof c.value === "boolean"),
        );
        if (eqClause) {
          const idxKey = `${dep.table}\0${eqClause.field}\0${String(eqClause.value)}`;
          let set = this.eqIndex.get(idxKey);
          if (!set) this.eqIndex.set(idxKey, (set = new Set()));
          set.add(key);
          entry.indexedKeys.push("E:" + idxKey);
        } else {
          let set = this.tableWide.get(dep.table);
          if (!set) this.tableWide.set(dep.table, (set = new Set()));
          set.add(key);
          entry.indexedKeys.push("T:" + dep.table);
        }
      } else if (dep.kind === "raw") {
        for (let j = 0; j < dep.tables.length; j++) {
          const t = dep.tables[j]!;
          let set = this.tableWide.get(t);
          if (!set) this.tableWide.set(t, (set = new Set()));
          set.add(key);
          entry.indexedKeys.push("T:" + t);
        }
      }
    }
    return entry;
  }

  invalidateChanges(changes?: readonly RowChange[]) {
    if (!changes || changes.length === 0) {
      this.clear();
      return;
    }
    for (let i = 0; i < changes.length; i++) {
      const change = changes[i]!;
      const candidates = new Set<string>();
      const wide = this.tableWide.get(change.table);
      if (wide) {
        for (const k of wide) candidates.add(k);
      }
      const addRowEqKeys = (row: Record<string, unknown> | null | undefined) => {
        if (!row) return;
        for (const field in row) {
          const val = row[field];
          if (typeof val === "string" || typeof val === "number" || typeof val === "boolean") {
            const set = this.eqIndex.get(`${change.table}\0${field}\0${String(val)}`);
            if (set) {
              for (const k of set) candidates.add(k);
            }
            // SQLite stores booleans as 0/1; raw SQL mutations emit numeric 0/1
            // while query predicates may index boolean true/false.
            if (val === 0 || val === 1) {
              const boolSet = this.eqIndex.get(`${change.table}\0${field}\0${val === 1 ? "true" : "false"}`);
              if (boolSet) {
                for (const k of boolSet) candidates.add(k);
              }
            } else if (typeof val === "boolean") {
              const numSet = this.eqIndex.get(`${change.table}\0${field}\0${val ? "1" : "0"}`);
              if (numSet) {
                for (const k of numSet) candidates.add(k);
              }
            }
          }
        }
      };
      addRowEqKeys(change.before);
      addRowEqKeys(change.after);
      if (candidates.size === 0) continue;
      for (const key of candidates) {
        const entry = this.items.get(key);
        if (!entry) continue;
        let hit = !change.before && !change.after;
        if (!hit) {
          for (let d = 0; d < entry.dependencies.length; d++) {
            const dep = entry.dependencies[d]!;
            if (
              (change.before && matchesReadDependency(dep, change.before, change.table)) ||
              (change.after && matchesReadDependency(dep, change.after, change.table))
            ) {
              hit = true;
              break;
            }
          }
        }
        if (hit) this.removeKey(key, entry);
      }
    }
  }
}

type Input = Record<string, unknown>;
export interface ReleaseFence {
  operation: string;
  expectedBackendRelease: string | null;
  revert?: boolean;
  previousBackendRelease?: string;
}
type Handler = [string, string, string, number?];
export interface FunctionTrace {
  traceId: string;
  /** Wall time deliberately spent collecting verified session receipts. */
  batchWaitMs?: number;
  release?: string;
  parentTraceId?: string;
  enqueuedIds?: string[];
  subscription?: string;
  workloadId?: string;
  providerCalls?: number;
  activatedAt?: number;
  providerReservedCents?: number;
  providerChargedCents?: number;
  providerSettledCalls?: number;
  readTables: string[];
  writtenTables: string[];
  sqlStatements: number;
  rowsRead: number;
  rowsWritten: number;
  retries: number;
  storageCalls: number;
}

interface Isolate {
  runCompute(input: { path: string; args: unknown; userId: string | null; allowInternal: boolean },
    progress: (percent: number) => Promise<void>): Promise<string>;
  describe(): Promise<string>;
  plans?(): Promise<string>;
  run(
    input: Input,
    database: (request: string) => string,
    storage: (request: string) => Promise<string>,
  ): Promise<string>;
}

interface Dependencies {
  context: () => LiveHubRuntimeContext;
  computeTail?: (release: string) => Fetcher | undefined;
  onIsolate?: (release: string) => void;
  sql: LiveSql;
  storage: (request: Input, baseUrl: string, user: LiveUser | null) => Promise<unknown>;
  loader?: WorkerLoader;
  projectId: () => string;
  anonymous: () => boolean;
  manifest: () => Input | null;
  applySchema: (schema: unknown) => unknown;
  setManifest: (manifest: Input, version: string) => void;
  maxPayload: () => number;
  now: () => number;
  assertActive: () => void;
  charge: (kind: "deploys" | "attempts") => void;
  budget: (bytes: number) => void;
  search: SearchOperations;
  read: (query: string, params: unknown[]) => Input[];
  commit: (db: FunctionDatabase, save: () => void) => number;
  latestSeq: (topic: string) => number;
  shard: (instance: string, request: Input) => Promise<{ id: string; hub: string; key: string }>;
  stage: (request: Input, save: Array<() => void>, trace: FunctionTrace) => unknown;
  checkpoint: (id: string, pending: Input, startedAt: number) => void;
  syncAlarm: () => Promise<unknown>;
  provider?: (request: CapabilityRequest, report: (reserved:number, charged?:number) => void) => Promise<string>;
  queueReload: () => () => void;
}

function bounded(value: unknown, size: number, what: string): asserts value is string {
  if (
    typeof value !== "string" ||
    !value ||
    value.length > size ||
    (value.length * 3 > size && sharedEncoder.encode(value).byteLength > size)
  ) {
    throw new LiveError("invalid", `Invalid ${what} (maximum ${size} bytes).`);
  }
}

function handlers(manifest: Input): Handler[] {
  const result: Handler[] = [];
  const paths = new Set<string>();
  for (const [key, kind] of [
    ["queries", "query"],
    ["mutations", "mutation"],
    ["actions", "action"],
  ] as const) {
    const items = manifest[key];
    if (!Array.isArray(items)) throw new LiveError("invalid", "Malformed function manifest.");
    for (const entry of items) {
      if (
        !entry ||
        entry.kind !== kind ||
        typeof entry.path !== "string" ||
        !entry.path ||
        entry.path.length > 256 ||
        paths.has(entry.path) ||
        !["public", "internal"].includes(entry.visibility)
      ) {
        throw new LiveError("invalid", "Invalid or duplicate function.");
      }
      paths.add(entry.path);
      if (entry.edgeCache !== undefined) {
        if (kind !== "query" || entry.visibility !== "public" || !entry.edgeCache || typeof entry.edgeCache !== "object") {
          throw new LiveError("invalid", "Edge cache configuration is only valid on public queries.");
        }
        const ttlSec = entry.edgeCache.ttlSec;
        const swrSec = entry.edgeCache.swrSec;
        if (!Number.isInteger(ttlSec) || ttlSec < 1 || ttlSec > 3_600) {
          throw new LiveError("invalid", "Invalid query edge cache ttlSec. Use 1 to 3600 seconds.");
        }
        if (swrSec !== undefined && (!Number.isInteger(swrSec) || swrSec < 0 || swrSec > 86_400)) {
          throw new LiveError("invalid", "Invalid query edge cache swrSec. Use 0 to 86400 seconds.");
        }
      }
      const cpu = entry.computeCpuMs;
      if (cpu !== undefined) {
        if (kind !== "action" || !Number.isInteger(cpu) || cpu < 1 || cpu > 30_000)
          throw new LiveError("invalid", "Invalid compute budget. Use 1 to 30000 ms.");
        result.push([entry.path, kind, entry.visibility, cpu]);
      } else {
        result.push([entry.path, kind, entry.visibility]);
      }
    }
  }
  for (const [key, kind] of [
    ["queues", "queue"],
    ["workflows", "workflow"],
  ] as const) {
    const entries = manifest[key] ?? [];
    if (!Array.isArray(entries)) throw new LiveError("invalid", "Malformed background handlers.");
    const names = new Set<string>();
    for (const { path, name } of entries) {
      bounded(name, 96, "handler name");
      bounded(path, 256, "handler path");
      if (names.has(name) || paths.has(path)) throw new LiveError("invalid", "Duplicate background handler.");
      paths.add(path);
      names.add(name);
      result.push([path, kind, "internal"]);
    }
  }
  if (Array.isArray(manifest.httpRoutes) && manifest.httpRoutes.length)
    result.push(["@http", "httpRouter", "public"]);
  return result;
}

function canonical(value: unknown, depth = 0): unknown {
  if (depth > 64) throw new LiveError("invalid", "Arguments too deeply nested.");
  if (Array.isArray(value)) return value.map((item) => canonical(item, depth + 1));
  if (!value || typeof value !== "object") return value;
  return Object.fromEntries(
    Object.keys(value)
      .sort()
      .map((key) => [key, canonical((value as Input)[key], depth + 1)]),
  );
}

async function deadline<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new LiveError("unavailable", "Hosted function timed out.")), 5000);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

export class HostedFunctions {
  // A DO is the single writer for its SQLite store. Never hold a transaction
  // across an RPC. Mutations run optimistically on attempt 0; contended retries
  // serialize cleanly on sorted predicate keys via KeyLockManager.
  private revision = 0;
  private generation = 0;
  private readonly slots = new InvocationSlots();
  private sessionMemory?: SessionMemory;
  private sessionBatches?: SessionBatches;
  private readonly keyLocks = new KeyLockManager();
  private readonly cache = new ReadCache();
  private readonly queryCache = new QueryResultCache();
  private readonly inFlightQueries = new Map<string, InFlightQuery>();
  private readonly deterministicPaths = new Set<string>();
  private readonly recentChanges: Array<{ rev: number; changes: readonly RowChange[] | null }> = [];
  private cachedManifest?: {
    manifest: Input;
    handlerMap: Map<string, Handler>;
    edgeCaches: Map<string, { ttlSec: number; swrSec?: number }>;
  };
  private cachedCode?: { release: string; vars: string; env: Record<string, string> };
  private cachedSchema?: SchemaSnapshot;
  private cachedPlans?: { release: string; plans: Map<string, FastPlan> };
  private plansLoading?: { release: string; promise: Promise<Map<string, FastPlan>> };

  readonly compute: HostedCompute;

  constructor(private readonly deps: Dependencies) {
    this.compute = new HostedCompute({
      generation: () => this.generation,
      sql: deps.sql, now: deps.now, context: deps.context, assertActive: deps.assertActive,
      checkStorage: deps.budget, syncAlarm: deps.syncAlarm, charge: () => deps.charge("attempts"),
      resolve: (path, allowInternal) => {
        const entry = this.getActiveManifest()?.handlerMap.get("action\0" + path);
        const cpuMs = entry?.[3];
        const release = this.getActiveCode()?.release;
        if (!entry || !cpuMs || (!allowInternal && entry[2] !== "public") || !release)
          throw new LiveError("not_found", "Compute handler not found.");
        if (!deps.sql.exec("SELECT 1 FROM _live_fn_history WHERE active=? AND anonymous=?",
          release, Number(deps.anonymous())).length)
          throw new LiveError("conflict", "Redeploy compute handlers after claiming the project.");
        return {
          cpuMs, release,
          run: (args, userId, progress) =>
            this.isolate(release, undefined, cpuMs).runCompute({ path, args, userId, allowInternal }, progress),
        };
      },
    });
  }

  invalidateMetadata() {
    this.cachedManifest = undefined;
    this.cachedCode = undefined;
    this.cachedSchema = undefined;
    this.cachedPlans = undefined;
    this.plansLoading = undefined;
    this.deterministicPaths.clear();
  }

  changed(replaced = false, changes?: readonly RowChange[]) {
    this.revision++;
    const hasChanges = !replaced && !!changes && changes.length > 0;
    this.recentChanges.push({ rev: this.revision, changes: hasChanges ? changes : null });
    if (this.recentChanges.length > RECENT_CHANGES_LIMIT) this.recentChanges.shift();
    if (!hasChanges) {
      this.cache.clear();
      this.queryCache.clear();
      for (const flight of this.inFlightQueries.values()) flight.invalidated = true;
    } else {
      this.cache.invalidateChanges(changes);
      this.queryCache.invalidateChanges(changes);
    }
    if (replaced) {
      this.generation++;
      this.sessionBatches?.clear();
      this.sessionMemory?.clear();
      this.invalidateMetadata();
    }
  }

  private batches() {
    const { sql, read, now, assertActive, search } = this.deps;
    return this.sessionBatches ??= new SessionBatches({
      now, assertActive, context: this.deps.context,
      stale: (revision, deps) => this.dependenciesInvalidatedSince(revision, deps),
      database: () => new FunctionDatabase(sql, read, this.getActiveSchema(), true, this.deps.maxPayload(), search),
      commit: db => this.deps.commit(db, () => {}),
    });
  }

  private isReadConflict(startRevision: number, db: FunctionDatabase, batch?: ReturnType<SessionBatches["observe"]>): boolean {
    if (this.revision === startRevision) return false;
    if (batch?.changed(this.revision)) return true;
    if (db.reads.size === 0) return false;
    // Conservatively treat any read without tracked dependencies as conflicting
    if (db.dependencies.length === 0) return true;
    return this.dependenciesInvalidatedSince(startRevision, db.dependencies);
  }

  private getFastPlansSyncOrLoad(release: string): Map<string, FastPlan> | Promise<Map<string, FastPlan>> {
    if (this.cachedPlans?.release === release) return this.cachedPlans.plans;
    if (this.plansLoading?.release === release) return this.plansLoading.promise;
    const promise = (async () => {
      const map = new Map<string, FastPlan>();
      try {
        // Loading plan metadata is part of this request. The selected
        // fast path or handler below counts the actual call.
        const isolate = this.loadIsolate(release);
        if (typeof isolate.plans === "function") {
          const raw = await deadline(isolate.plans());
          if (typeof raw === "string" && raw.length <= 256 * 1024) {
            const parsed = JSON.parse(raw) as unknown;
            if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
              for (const [fnPath, plan] of Object.entries(parsed as Record<string, unknown>)) {
                if (isValidFastPlan(plan)) {
                  map.set(fnPath, plan);
                }
              }
            }
          }
        }
      } catch {
        // Older bundles or mock isolates without `plans()` simply use isolate.run().
      }
      if (this.cachedCode?.release === release || !this.cachedCode) {
        this.cachedPlans = { release, plans: map };
      }
      if (this.plansLoading?.release === release) {
        this.plansLoading = undefined;
      }
      return map;
    })();
    this.plansLoading = { release, promise };
    return promise;
  }

  private dependenciesInvalidatedSince(startRevision: number, deps: readonly ReadDependency[]): boolean {
    if (this.revision === startRevision) return false;
    const count = this.revision - startRevision;
    if (count > this.recentChanges.length) return true;
    for (let i = this.recentChanges.length - count; i < this.recentChanges.length; i++) {
      const rec = this.recentChanges[i];
      if (!rec || rec.changes === null) return true;
      for (let c = 0; c < rec.changes.length; c++) {
        const change = rec.changes[c]!;
        if (!change.before && !change.after) return true;
        for (let d = 0; d < deps.length; d++) {
          const dep = deps[d]!;
          if (
            (change.before && matchesReadDependency(dep, change.before, change.table)) ||
            (change.after && matchesReadDependency(dep, change.after, change.table))
          ) {
            return true;
          }
        }
      }
    }
    return false;
  }

  private getActiveManifest(): {
    manifest: Input;
    handlerMap: Map<string, Handler>;
    edgeCaches: Map<string, { ttlSec: number; swrSec?: number }>;
  } | null {
    if (this.cachedManifest) return this.cachedManifest;
    const manifest = this.deps.manifest();
    if (!manifest) return null;
    const list = handlers(manifest);
    const handlerMap = new Map<string, Handler>();
    for (let i = 0; i < list.length; i++) {
      const h = list[i]!;
      handlerMap.set(h[1] + "\0" + h[0], h);
    }
    const edgeCaches = new Map<string, { ttlSec: number; swrSec?: number }>();
    if (Array.isArray(manifest.queries)) {
      for (const entry of manifest.queries) {
        if (
          entry &&
          entry.visibility === "public" &&
          typeof entry.path === "string" &&
          entry.edgeCache &&
          typeof entry.edgeCache === "object" &&
          Number.isInteger(entry.edgeCache.ttlSec) &&
          entry.edgeCache.ttlSec >= 1 &&
          entry.edgeCache.ttlSec <= 3_600
        ) {
          const swrSec =
            Number.isInteger(entry.edgeCache.swrSec) && entry.edgeCache.swrSec > 0 && entry.edgeCache.swrSec <= 86_400
              ? (entry.edgeCache.swrSec as number)
              : undefined;
          edgeCaches.set(entry.path, { ttlSec: entry.edgeCache.ttlSec as number, ...(swrSec ? { swrSec } : {}) });
        }
      }
    }
    this.cachedManifest = { manifest, handlerMap, edgeCaches };
    return this.cachedManifest;
  }

  getQueryEdgeCache(path: string): { ttlSec: number; swrSec?: number } | undefined {
    return this.getActiveManifest()?.edgeCaches.get(path);
  }

  hasExecutableDeployment(): boolean {
    // Reuse the same cached code record that invocation needs.
    return this.getActiveCode() !== null;
  }

  private getActiveCode(): { release: string; vars: string; env: Record<string, string> } | null {
    if (this.cachedCode) return this.cachedCode;
    const current = this.deps.sql.exec<{ release: string; vars: string }>(
      "SELECT release, vars FROM _live_fn_code WHERE id = 1",
    )[0];
    if (!current) return null;
    this.cachedCode = {
      release: current.release,
      vars: current.vars,
      env: JSON.parse(current.vars) as Record<string, string>,
    };
    return this.cachedCode;
  }

  private getActiveSchema(): SchemaSnapshot {
    if (this.cachedSchema) return this.cachedSchema;
    const schema = this.deps.sql.exec<{ snapshot_json: string }>("SELECT snapshot_json FROM _live_app_schema WHERE id = 1")[0];
    this.cachedSchema = schema ? (JSON.parse(schema.snapshot_json) as SchemaSnapshot) : { tables: [], version: 0 };
    return this.cachedSchema;
  }

  init() {
    this.compute.init();
    this.deps.sql.exec(`CREATE TABLE IF NOT EXISTS _live_fn_history (
      id INTEGER PRIMARY KEY CHECK(id=1), active TEXT, anonymous INTEGER, previous TEXT, manifest TEXT, source TEXT, schema_json TEXT
    )`);
    this.deps.sql.exec(
      "CREATE TABLE IF NOT EXISTS _live_fn_spend (subject TEXT PRIMARY KEY, day INTEGER, cents INTEGER)",
    );
    this.deps.sql.exec("CREATE INDEX IF NOT EXISTS _live_fn_spend_day ON _live_fn_spend(day)");
    this.deps.sql.exec(`CREATE TABLE IF NOT EXISTS _live_fn_code (
      id INTEGER PRIMARY KEY CHECK (id = 1), release TEXT NOT NULL, source TEXT NOT NULL, vars TEXT NOT NULL
    )`);
    this.deps.sql.exec(`CREATE TABLE IF NOT EXISTS _live_fn_pair (
      id INTEGER PRIMARY KEY CHECK (id = 1), pending TEXT, operation TEXT, active TEXT, previous TEXT, version TEXT
    )`);
    // New stores avoid maintaining a second B-tree for the receipt key.
    // Existing tables keep their original layout and replay window.
    this.deps.sql.exec(`CREATE TABLE IF NOT EXISTS _live_fn_receipts (
      key TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, result TEXT NOT NULL, expires INTEGER NOT NULL
    ) WITHOUT ROWID`);
    this.deps.sql.exec("CREATE INDEX IF NOT EXISTS _live_fn_expiry ON _live_fn_receipts(expires)");
  }

  private isolate(release: string, source?: string, computeCpuMs?: number): Isolate {
    if (source === undefined) this.deps.onIsolate?.(release);
    return this.loadIsolate(release, source, computeCpuMs);
  }

  private loadIsolate(release: string, source?: string, computeCpuMs?: number): Isolate {
    const { loader, sql } = this.deps;
    if (!loader || !sql.transactionSync) throw new LiveError("unavailable", "Hosted execution is unavailable.");
    // Cache identity is platform-issued, tenant-specific and independent of
    // the display version. Even the same app version gets a new isolate on redeploy.
    // A supplied bundle is being validated during deploy or rollback.
    // It consumes a deploy quota, never a user function call.
    // Never share globals with transactional handlers. The loader caches
    // by project and release. Each entrypoint enforces its own smaller cap.
    const id = this.deps.projectId() + ":" + release + (computeCpuMs ? ":compute" : "");
    return loader
      .get(id, () => {
        const code =
          source ??
          sql.exec<{ source: string }>("SELECT source FROM _live_fn_code WHERE release = ?", release)[0]?.source;
        if (!code) throw new LiveError("conflict", "Deployment changed.");
        const tail = computeCpuMs && this.deps.computeTail?.(release);
        return {
          ...(tail && { tails: [tail] }),
          compatibilityDate: "2026-08-01",
          limits: { cpuMs: computeCpuMs ? 30_000 : 50, subRequests: 110 },
          mainModule: "handlers.js",
          modules: workerModules(code),
          globalOutbound: null,
        };
      })
      .getEntrypoint(undefined, computeCpuMs ? { limits: { cpuMs: computeCpuMs, subRequests: 110 } } : undefined) as unknown as Isolate;
  }

  private schema() {
    const raw =
      this.deps.sql.exec<{ snapshot_json: string }>(
        "SELECT snapshot_json FROM _live_app_schema WHERE id=1",
      )[0]?.snapshot_json ?? "";
    return raw ? JSON.stringify(JSON.parse(raw).tables) : "";
  }

  // The site writer reserves a single-use token before storing its R2 barrier.
  // A timed-out commit and a recovery race only here, in the hub transaction.
  private pair() {
    return this.deps.sql.exec<{
      pending: string | null; operation: string | null; active: string | null; previous: string | null; version: string | null;
    }>("SELECT pending,operation,active,previous,version FROM _live_fn_pair WHERE id=1")[0];
  }

  beginPair(fence: ReleaseFence) {
    this.deps.assertActive();
    const state = this.inspect();
    if (this.deps.anonymous() || !fence.operation || state.release !== fence.expectedBackendRelease ||
        (fence.revert && (!state.previous?.compatible || !state.previous.release ||
          state.previous.release !== fence.previousBackendRelease)))
      throw new LiveError("conflict", "Backend release changed or no compatible previous pair.");
    this.deps.sql.exec(
      "INSERT INTO _live_fn_pair (id,pending) VALUES (1,?) ON CONFLICT(id) DO UPDATE SET pending=excluded.pending",
      fence.operation,
    );
    return { ok: true };
  }

  resolvePair(operation: string) {
    const pair = this.pair();
    if (pair?.pending === operation) this.deps.sql.exec("UPDATE _live_fn_pair SET pending=NULL WHERE id=1");
    return pair?.operation === operation ? { release: pair.active, version: pair.version } : null;
  }

  inspect() {
    const { sql } = this.deps;
    const active = sql.exec<{ release: string; vars: string }>(
      "SELECT release,vars FROM _live_fn_code WHERE id=1",
    )[0];
    const history = sql.exec<{ previous: string; manifest: string; schema_json: string }>(
      "SELECT previous,manifest,schema_json FROM _live_fn_history WHERE active=? AND anonymous=?",
      active?.release ?? "",
      Number(this.deps.anonymous()),
    )[0];
    const manifest = this.deps.manifest();
    const pair = history?.previous ? this.pair() : undefined;
    const describe = (m: Input | null) =>
      m ? handlers(m).map(([path, kind, visibility, computeCpuMs]) => ({ path, kind, visibility, ...(computeCpuMs && {computeCpuMs}) })) : [];
    return {
      release: active?.release ?? null,
      version: manifest?.version ?? null,
      keys: Object.keys(JSON.parse(active?.vars ?? "{}")).sort(),
      handlers: active ? describe(manifest) : [],
      previous: history?.previous
        ? {
            ...(pair?.active === active?.release && pair?.previous && { release: pair.previous }),
            version: history.previous,
            compatible: history.schema_json === this.schema(),
            handlers: describe(JSON.parse(history.manifest)),
          }
        : null,
    };
  }

  async rollback(expected: unknown, fence?: ReleaseFence) {
    const state = this.inspect();
    if (!expected || expected !== state.release || !state.previous?.compatible)
      throw new LiveError("conflict", "Release changed or no compatible previous backend.");
    const old = this.deps.sql.exec<{ manifest: string; source: string }>(
      "SELECT manifest,source FROM _live_fn_history WHERE active=?",
      expected,
    )[0]!;
    return this.deploy({
      bundle: old.source,
      manifest: JSON.parse(old.manifest),
      version: state.previous.version,
      expectedDeployment: state.version,
    }, fence);
  }

  async deploy(input: Input, fence?: ReleaseFence) {
    const { bundle, manifest, version } = input;
    bounded(bundle, 768 * 1024, "function bundle");
    bounded(version, 128, "version");
    if (!manifest || typeof manifest !== "object" || Array.isArray(manifest))
      throw new LiveError("invalid", "Missing manifest.");
    if (version !== version.trim() || ("version" in manifest && manifest.version !== version)) {
      throw new LiveError("invalid", "Deployment version must match manifest version.");
    }
    const expected = handlers(manifest as Input);
    const env = input.env === undefined ? {} : input.env;
    if (
      !env || typeof env !== "object" ||
      Array.isArray(env) ||
      Object.entries(env).some(
        ([key, value]) => !/^[A-Za-z_][A-Za-z0-9_]{0,127}$/.test(key) || typeof value !== "string",
      )
    ) {
      throw new LiveError("invalid", "Invalid function environment.");
    }
    const vars = JSON.stringify(env);
    bounded(vars, 64 * 1024, "function environment");
    const generation = this.generation;
    const release = crypto.randomUUID();
    this.deps.charge("deploys");
    const isolate = this.isolate(release, bundle);
    let description: string;
    try {
      description = await deadline(isolate.describe());
    } catch {
      throw new LiveError("invalid", "Invalid function bundle. Check imports and Worker compatibility.");
    }
    if (description !== JSON.stringify(expected))
      throw new LiveError("invalid", "Bundle does not match function manifest.");
    const deployedPlans = new Map<string, FastPlan>();
    if (typeof isolate.plans === "function") {
      try {
        const rawPlans = await deadline(isolate.plans());
        if (typeof rawPlans === "string" && rawPlans.length <= 256 * 1024) {
          const parsedPlans = JSON.parse(rawPlans) as unknown;
          if (parsedPlans && typeof parsedPlans === "object" && !Array.isArray(parsedPlans)) {
            for (const [fnPath, plan] of Object.entries(parsedPlans as Record<string, unknown>)) {
              if (isValidFastPlan(plan)) deployedPlans.set(fnPath, plan);
            }
          }
        }
      } catch {
        // Ignore invalid plans cleanly; isolate.run() remains the fallback.
      }
    }
    this.deps.assertActive();
    if (generation !== this.generation) throw new LiveError("conflict", "Deployment changed.");
    const { schemaResult, broadcast } = this.deps.sql.transactionSync!(() => {
      // Check in the same transaction as schema and code activation, after
      // compilation. null intentionally means "no deployment yet".
      if (input.expectedDeployment !== undefined) {
        const active =
          this.deps.sql.exec<{ version: string }>("SELECT version FROM _live_app_manifest WHERE id = 1")[0]?.version ??
          null;
        if (active !== input.expectedDeployment || active === version.trim()) {
          throw new LiveError("conflict", "Application deployment changed. Refresh before publishing.");
        }
      }
      if (fence) {
        const pair = this.pair();
        const active = this.deps.sql.exec<{ release: string }>("SELECT release FROM _live_fn_code WHERE id=1")[0];
        if (pair?.pending !== fence.operation || input.expectedDeployment === undefined ||
            (active?.release ?? null) !== fence.expectedBackendRelease ||
            (fence.revert && !this.inspect().previous?.compatible))
          throw new LiveError("conflict", "Application release changed. Inspect before retrying.");
        this.deps.sql.exec(
          "UPDATE _live_fn_pair SET pending=NULL,operation=?,active=?,previous=?,version=? WHERE id=1",
          fence.operation, release, fence.expectedBackendRelease, version,
        );
      }
      const oldSchema = this.schema();
      const prior = this.deps.sql.exec<{
        version: string;
        manifest_json: string;
        vars: string;
        source: string;
      }>(
        `SELECT m.version,m.manifest_json,c.vars,c.source FROM _live_fn_code c JOIN _live_fn_history h ON h.active=c.release
         JOIN _live_app_manifest m ON m.id=c.id WHERE h.anonymous=?`,
        Number(this.deps.anonymous()),
      )[0];
      const schemaResult =
        input.schema === undefined || input.schema === null ? null : this.deps.applySchema(input.schema);
      // setManifest invalidates the previous executable. Read its environment
      // in this transaction first. An explicit empty object clears the store.
      const activeVars = input.env === undefined
        ? this.deps.sql.exec<{ vars: string }>("SELECT vars FROM _live_fn_code WHERE id = 1")[0]?.vars ?? "{}"
        : vars;
      this.deps.setManifest({ ...manifest, version }, version);
      this.deps.sql.exec(
        "INSERT OR REPLACE INTO _live_fn_code (id, release, source, vars) VALUES (1, ?, ?, ?)",
        release,
        bundle,
        activeVars,
      );
      // Never resurrect old secrets or run pre-claim code with owner credentials.
      const keep = prior && prior.vars === activeVars && prior.version !== version;
      this.deps.sql.exec("INSERT OR REPLACE INTO _live_fn_history VALUES (1,?,?,?,?,?,?)",
        release, Number(this.deps.anonymous()), keep ? prior.version : null, keep ? prior.manifest_json : null,
        keep ? prior.source : null, keep ? oldSchema : null);
      const broadcast = this.deps.queueReload();
      this.deps.budget(0);
      return { schemaResult, broadcast };
    });
    this.changed(true);
    this.cachedPlans = { release, plans: deployedPlans };
    broadcast();
    await this.deps.syncAlarm();
    return { ok: true, version, release, schemaResult };
  }

  async invoke(
    kind: string,
    body: Input,
    user: LiveUser | null,
    server: boolean,
    baseUrl: string,
    trace: FunctionTrace,
    acknowledge?: (value: unknown) => void,
    admission: SessionAdmission = this.deps.context(),
  ) {
    const { sql, now } = this.deps;
    const generation = this.generation;
    if (body.expectedSubject !== undefined && body.expectedSubject !== (user?.id ?? null)) {
      throw new LiveError("unauthorized", "Queued function belongs to a different session.");
    }
    const path = body.path;
    bounded(path, 256, "function path");
    const activeManifest = this.getActiveManifest();
    const manifest = activeManifest?.manifest ?? null;
    if (body.expectedVersion !== undefined && body.expectedVersion !== manifest?.version)
      throw new LiveError("conflict", "Deployment changed. Reload functions.");
    const entry = activeManifest?.handlerMap.get(kind + "\0" + path);
    if (!(kind === "query" && path === "@snapshot") && (!entry || entry[3] !== undefined || (!server && entry[2] !== "public")))
      throw new LiveError("not_found", "Function not found.");
    const current = this.getActiveCode();
    if (!current) throw new LiveError("not_found", "No executable deployment found.");
    trace.release = current.release;
    if (typeof manifest?.activatedAt === "number") trace.activatedAt = manifest.activatedAt;
    trace.providerCalls = 0;
    if (
      kind === "query" &&
      typeof body.subscription === "string" &&
      /^[a-f0-9-]{36}$/.test(body.subscription)
    )
      trace.subscription = body.subscription;
    const args = body.args ?? {};
    const maxPayload = this.deps.maxPayload();
    const serialized = JSON.stringify(args);
    bounded(serialized, maxPayload, "arguments");

    let key: string | undefined;
    let fingerprint: string | undefined;
    if (body.idempotencyKey !== undefined) {
      if (kind !== "mutation") throw new LiveError("invalid", "Only mutations accept idempotency keys.");
      bounded(body.idempotencyKey, 256, "idempotency key");
      [key, fingerprint] = await Promise.all([
        sha256Hex(JSON.stringify([server, user?.id, body.idempotencyKey])),
        sha256Hex(JSON.stringify([path, canonical(args)])),
      ]);
    }

    const check = () => {
      this.deps.assertActive();
      if (this.generation !== generation) throw new LiveError("conflict", "Deployment changed during invocation.");
    };
    const receipt = () => {
      if (!key) return null;
      const row = sql.exec<{ fingerprint: string; result: string }>(
        "SELECT fingerprint, result FROM _live_fn_receipts WHERE key = ? AND expires > ?",
        key,
        now(),
      )[0];
      if (!row) return null;
      if (row.fingerprint !== fingerprint)
        throw new LiveError("conflict", "Idempotency key already used for a different mutation.");
      return { value: JSON.parse(row.result).value, deduplicated: true };
    };
    check();
    const prior = receipt();
    if (prior) return prior;

    // Fast path for deterministic, pure queries: predicate-tracked cache and
    // in-flight singleflight coalescing. Valid FastQueryPlans are provably
    // principal-independent (the bundler forbids ctx.user and runFastPlan takes
    // no user), so they share a cross-user `*` cache key after visibility checks
    // pass. Non-FastPlan isolate queries remain strictly principal-isolated.
    const principalQueryCacheKey =
      kind === "query"
        ? `${current.release}\0${path}\0${serialized}\0${server ? "1" : "0"}\0${serializeCachePrincipal(user)}`
        : undefined;
    const sharedQueryCacheKey =
      kind === "query" && path !== "@snapshot"
        ? `${current.release}\0${path}\0${serialized}\0*`
        : undefined;

    let warmFastPlan: FastPlan | undefined;
    let warmValidatedArgs: Record<string, unknown> | null = null;
    let warmFastQueryEligible = false;
    if ((kind === "query" || kind === "mutation") && path !== "@snapshot" && this.cachedPlans?.release === current.release) {
      const candidate = this.cachedPlans.plans.get(path);
      if (candidate && candidate.kind === kind) {
        const snapshot = this.getActiveSchema();
        const vArgs = validateFastArgs(candidate.args, args);
        if (vArgs !== null && canRunFastPlan(candidate, snapshot)) {
          warmFastPlan = candidate;
          warmValidatedArgs = vArgs;
          if (kind === "query") warmFastQueryEligible = true;
        }
      }
    }

    let queryCacheKey = warmFastQueryEligible ? sharedQueryCacheKey : principalQueryCacheKey;
    if (queryCacheKey !== undefined) {
      const hit = this.queryCache.get(queryCacheKey);
      if (hit) {
        this.deps.charge("attempts");
        this.deps.onIsolate?.(current.release);
        trace.readTables = hit.tables;
        const tableSeq = Object.fromEntries(
          hit.tables.map((table) => [table, this.deps.latestSeq("__fn:dirty:" + table)]),
        );
        return {
          value: hit.value,
          tables: hit.tables,
          tableSeq,
          dependencies: hit.dependencies,
          ...(hit.deltaSpec ? { deltaSpec: hit.deltaSpec } : {}),
          ...(hit.principalIndependent ? { principalIndependent: true } : {}),
          _preSerialized: { valueJson: hit.valueJson, tablesJson: hit.tablesJson },
        };
      }
      if (this.deterministicPaths.has(path)) {
        const existingFlight = this.inFlightQueries.get(queryCacheKey);
        if (existingFlight && existingFlight.generation === generation && !existingFlight.invalidated) {
          const shared = await existingFlight.promise;
          check();
          if (shared && !existingFlight.invalidated) {
            this.deps.charge("attempts");
            this.deps.onIsolate?.(current.release);
            trace.readTables = shared.tables;
            const tableSeq = Object.fromEntries(
              shared.tables.map((table) => [table, this.deps.latestSeq("__fn:dirty:" + table)]),
            );
            return {
              value: shared.value,
              tables: shared.tables,
              tableSeq,
              dependencies: shared.dependencies,
              ...(shared.deltaSpec ? { deltaSpec: shared.deltaSpec } : {}),
              ...(shared.principalIndependent ? { principalIndependent: true } : {}),
              _preSerialized: { valueJson: shared.valueJson, tablesJson: shared.tablesJson },
            };
          }
        }
      }
    }

    // Bundle-time declarative fast path (zero isolate hop, synchronous in-DO execution).
    let alreadyChargedAttempt0 = false;
    if ((kind === "query" || kind === "mutation") && path !== "@snapshot") {
      let fastPlan = warmFastPlan;
      let validatedArgs = warmValidatedArgs;
      if (this.cachedPlans?.release !== current.release) {
        // Charge attempt budget BEFORE any isolate work on cold restart.
        this.deps.charge("attempts");
        alreadyChargedAttempt0 = true;
        const loaded = this.getFastPlansSyncOrLoad(current.release);
        const plansMap = loaded instanceof Promise ? await loaded : loaded;
        check();
        const replayAfterPlans = receipt();
        if (replayAfterPlans) return replayAfterPlans;
        const candidate = plansMap?.get(path);
        if (candidate && candidate.kind === kind) {
          const snapshot = this.getActiveSchema();
          const vArgs = validateFastArgs(candidate.args, args);
          if (vArgs !== null && canRunFastPlan(candidate, snapshot)) {
            fastPlan = candidate;
            validatedArgs = vArgs;
            if (kind === "query" && sharedQueryCacheKey !== undefined) {
              queryCacheKey = sharedQueryCacheKey;
              const hitAfterColdLoad = this.queryCache.get(sharedQueryCacheKey);
              if (hitAfterColdLoad) {
                this.deps.onIsolate?.(current.release);
                trace.readTables = hitAfterColdLoad.tables;
                const tableSeq = Object.fromEntries(
                  hitAfterColdLoad.tables.map((table) => [table, this.deps.latestSeq("__fn:dirty:" + table)]),
                );
                return {
                  value: hitAfterColdLoad.value,
                  tables: hitAfterColdLoad.tables,
                  tableSeq,
                  dependencies: hitAfterColdLoad.dependencies,
                  ...(hitAfterColdLoad.deltaSpec ? { deltaSpec: hitAfterColdLoad.deltaSpec } : {}),
                  ...(hitAfterColdLoad.principalIndependent ? { principalIndependent: true } : {}),
                  _preSerialized: { valueJson: hitAfterColdLoad.valueJson, tablesJson: hitAfterColdLoad.tablesJson },
                };
              }
            }
          }
        }
      }
      if (fastPlan && validatedArgs !== null) {
        const snapshot = this.getActiveSchema();
        if (!alreadyChargedAttempt0) {
          this.deps.charge("attempts");
          alreadyChargedAttempt0 = true;
        }
        this.deps.onIsolate?.(current.release);
        const fastResult = this.runFastPlan(
          fastPlan,
          validatedArgs,
          snapshot,
          current,
          maxPayload,
          trace,
          kind === "query" ? sharedQueryCacheKey : queryCacheKey,
          path,
          acknowledge,
          key,
          fingerprint,
        );
        if (fastResult !== null) {
          return fastResult;
        }
        // Fallback to isolate execution must stay strictly principal-isolated.
        queryCacheKey = principalQueryCacheKey;
      }
    }

    let resolveFlight: ((entry: QueryCacheEntry | null) => void) | undefined;
    let ownFlight: InFlightQuery | undefined;
    if (queryCacheKey !== undefined && this.deterministicPaths.has(path) && !this.inFlightQueries.has(queryCacheKey)) {
      const promise = new Promise<QueryCacheEntry | null>((resolve) => {
        resolveFlight = resolve;
      });
      ownFlight = { revision: this.revision, generation, invalidated: false, promise };
      this.inFlightQueries.set(queryCacheKey, ownFlight);
    }

    const roomKey = kind === "mutation" && user && !key
      ? this.sessionMemory?.activeKey(path, (args as Input).room)
      : undefined;
    let admitted = false;
    let db: FunctionDatabase | undefined;
    let batchRead: ReturnType<SessionBatches["observe"]> | undefined;
    let settledFlight = false;
    const finishFlight = (entry: QueryCacheEntry | null) => {
      if (settledFlight || !ownFlight) return;
      settledFlight = true;
      if (this.inFlightQueries.get(queryCacheKey!) === ownFlight) {
        this.inFlightQueries.delete(queryCacheKey!);
      }
      resolveFlight?.(entry);
    };
    const measure = () => {
      if (!db) return;
      trace.sqlStatements += db.sqlStatements;
      trace.rowsRead += db.rowsRead;
      trace.readTables = [...db.reads];
      if (batchRead && !db.reads.has(batchRead.table)) trace.readTables.push(batchRead.table);
      trace.writtenTables = [...new Set(db.writes.map((w) => w.table.name))];
    };
    try {
      const wait = this.slots.acquire(
        (serialized.length + current.vars.length) * 2,
        kind === "query" || kind === "mutation",
        roomKey,
      );
      if (wait) await wait;
      admitted = true;
      if (wait) {
        check();
        const replay = receipt();
        if (replay) return replay;
        // Re-check query cache after waiting in slot queue
        if (queryCacheKey !== undefined) {
          const hitAfterWait = this.queryCache.get(queryCacheKey);
          if (hitAfterWait) {
            if (!alreadyChargedAttempt0) this.deps.charge("attempts");
            this.deps.onIsolate?.(current.release);
            trace.readTables = hitAfterWait.tables;
            const tableSeq = Object.fromEntries(
              hitAfterWait.tables.map((table) => [table, this.deps.latestSeq("__fn:dirty:" + table)]),
            );
            finishFlight(hitAfterWait);
            return {
              value: hitAfterWait.value,
              tables: hitAfterWait.tables,
              tableSeq,
              dependencies: hitAfterWait.dependencies,
              ...(hitAfterWait.deltaSpec ? { deltaSpec: hitAfterWait.deltaSpec } : {}),
              ...(hitAfterWait.principalIndependent ? { principalIndependent: true } : {}),
              _preSerialized: { valueJson: hitAfterWait.valueJson, tablesJson: hitAfterWait.tablesJson },
            };
          }
        }
      }
      const input = { kind, path, args, user, server, env: current.env };
      const snapshot = this.getActiveSchema();
      const maxAttempts = kind === "mutation" ? MUTATION_MAX_ATTEMPTS : DEFAULT_MAX_ATTEMPTS;
      let lastConflictLockKeys: string[] = [];
      let sessionCommand = false;
      for (let attempt = 0; attempt < maxAttempts; attempt++) {
        // A retry needs room for both the read and the staged write.
        // Preserve the original conflict instead of failing mid-attempt.
        if (sessionCommand && trace.storageCalls + 2 > MAX_STORAGE_CALLS) break;
        // Attempt 0 runs optimistically with zero locking; contended mutation
        // retries acquire sorted per-key FIFO locks across isolate.run + commit.
        let releaseLocks: (() => void) | undefined;
        if (attempt >= 1 && kind === "mutation" && lastConflictLockKeys.length > 0) {
          releaseLocks = await this.keyLocks.acquire(lastConflictLockKeys);
        }
        try {
          check();
          const replayBeforeAttempt = receipt();
          if (replayBeforeAttempt) return replayBeforeAttempt;
          if (!(attempt === 0 && alreadyChargedAttempt0)) {
            this.deps.charge("attempts");
          }
          trace.retries = attempt;
          measure();
          batchRead = undefined;
          const session = (db = new FunctionDatabase(
            sql,
            this.deps.read,
            snapshot,
            kind !== "query",
            maxPayload,
            this.deps.search,
            kind === "query" ? this.cache : undefined,
          ));
          let revision = this.revision;
          // A pure query can linearize at its first DB read. Capture the replay
          // cursors in that same turn. A subsequent read at a new revision still
          // requires a retry, as does interleaving with another capability.
          const cursors = new Map<string, number>();
          let pure = kind === "query";
          let split = false;
          const intents: Array<() => void> = [];
          const enqueued: string[] = [];
          let checkpoints = 0;
          let stepStart: { name: string; kind: string; time: number } | undefined;
          let active = true;
          let failed = false;
          let room: ReturnType<SessionMemory["begin"]> | undefined;
          let inlineSession = false;
          let batchApproval: { waitMs: number; until: number } | undefined;
          let grantedKey: ReturnType<typeof sessionPolicyGuard> | undefined;
          let sessionAuthError: LiveError | undefined;
          let verifying = false;
          let verifiedKeys: Awaited<ReturnType<typeof verifySessionKeys>> | undefined;
          let signedSubmission: Input | undefined;
          let storageWrite = false;
          let pendingCompute = 0;
          let queuedCompute: AbortController | undefined;
          let computeError: LiveError | undefined;
          let result: string;
          try {
            const isolate = this.isolate(current.release);
            result = await deadline(
              isolate.run(
                input,
                (request) => {
                  if (!active || failed) throw new Error("Closed invocation.");
                  try {
                    check();
                    if (pure && !session.reads.size) revision = this.revision;
                    const response = session.call(request);
                    if (pure) {
                      if (revision !== this.revision) split = true;
                      for (const table of session.reads) {
                        if (!cursors.has(table)) cursors.set(table, this.deps.latestSeq("__fn:dirty:" + table));
                      }
                    }
                    return response;
                  } catch {
                    failed = true;
                    queuedCompute?.abort();
                    throw new Error("Database operation failed.");
                  }
                },
                async (request) => {
                  if (!active || failed) throw new Error("Storage capability exhausted.");
                  try {
                    check();
                    pure = false;
                    bounded(request, 384 * 1024, "storage request");
                    const operation = JSON.parse(request);
                    const op = operation?.op;
                    if (op === "checkpoint" ? ++checkpoints > 65 : ++trace.storageCalls > MAX_STORAGE_CALLS)
                      throw new Error("Capability exhausted.");
                    if (op === "sessionGrant" || op === "sessionVerify" || op === "sessionCollect") {
                      if (kind !== "mutation" || !user || key || room)
                        throw Error("Direct approvals require an authenticated mutation.");
                      const access = this.deps.context();
                      if (op !== "sessionCollect" && !await sessionAdmitted(access, admission)) {
                        sessionAuthError = new LiveError("unauthorized", "Session access changed. Authenticate again.", 401);
                        throw sessionAuthError;
                      }
                      if (op === "sessionGrant") {
                        if (verifying) throw Error("Separate key registration from settlement.");
                        grantedKey = sessionPolicyGuard(access);
                        const grant = await grantSessionKey(access, operation.path, user, operation.publicKey, now());
                        return JSON.stringify(grant);
                      }
                      if (op === "sessionVerify") {
                        if (verifying) throw Error("One signed packet per invocation.");
                        verifying = sessionCommand = true;
                        verifiedKeys = await verifySessionKeys(access, path, operation.grants, now());
                        return JSON.stringify(verifiedKeys.frame);
                      }
                      if (!verifiedKeys || signedSubmission || operation.group !== (args as Input).group)
                        throw Error("Verify a matching packet before collecting.");
                      signedSubmission = operation;
                      return "null";
                    }
                    if (op === "sessionRead" || op === "sessionWrite") {
                      if (kind !== "mutation" || !user || key) throw Error("Session requires a direct authenticated mutation.");
                      if (verifying) throw Error("One session mode per invocation.");
                      if (op === "sessionRead") {
                        if (room) throw Error("One session per invocation.");
                        sessionCommand = true;
                        const at = now();
                        room = (this.sessionMemory ??= new SessionMemory()).begin(path, operation.room, at, operation.batch === true);
                        const hub = this.deps.context().hub;
                        if (room.batch) {
                          if (operation.inline !== true || operation.room !== (args as Input).room)
                            throw Error("Batch approval requires a matching inline session.");
                          if (operation.expectedHub !== hub)
                            return JSON.stringify({ data: null, now: at, path, hub, inline: true, slot: null });
                          inlineSession = true;
                          batchRead = this.batches().observe(session, this.revision, room.batch);
                          return JSON.stringify({ data: room.data, now: at, path, hub, inline: true, slot: batchRead.value });
                        }
                        if (operation.inline === true && operation.expectedHub === hub) {
                          // Same budget, dependencies and conflict detection as
                          // query("sessions").where({path, room}).first().
                          const rows = session.call(JSON.stringify({
                            op: "read", table: "sessions", where: { path, room: operation.room }, limit: 1,
                          }));
                          inlineSession = true;
                          // FunctionDatabase already serialized the rows. Keep
                          // the (potentially large) checkpoint opaque here.
                          const meta = JSON.stringify({ data: room.data, now: at, path, hub, inline: true });
                          return meta.slice(0, -1) + ',"rows":' + rows + '}';
                        }
                        return JSON.stringify({ data: room.data, now: at, path, hub });
                      }
                      if (!room || room.batch) throw Error("Read session before staging a change.");
                      room.stage(operation.data, operation.until);
                      return "null";
                    }
                    if (op === "compute") {
                      if (kind !== "action") throw new Error("Denied.");
                      // CPU reservations are irreversible. Never rerun this
                      // action automatically after an optimistic read conflict.
                      storageWrite = true;
                      pendingCompute++;
                      try {
                        const value = await this.compute.run(operation.path, operation.args, user, server,
                          () => (queuedCompute ??= new AbortController()).signal);
                        if (!active || failed) throw new Error("Closed invocation.");
                        check();
                        const response = JSON.stringify(value);
                        bounded(response, 384 * 1024, "compute response");
                        return response;
                      } catch (err) {
                        if (err instanceof LiveError) computeError = err;
                        throw err;
                      } finally {
                        pendingCompute--;
                      }
                    }
                    if (op === "ai" || op === "email") {
                      if (kind === "query" || kind === "mutation" || !this.deps.provider)
                        throw new Error("Denied.");
                      if (
                        !sql.exec(
                          "SELECT 1 FROM _live_fn_history WHERE active=? AND anonymous=0",
                          current.release,
                        ).length
                      )
                        throw new Error("Owner deployment required.");
                      storageWrite = true;
                      trace.providerCalls = (trace.providerCalls ?? 0) + 1;
                      return JSON.stringify(
                        await this.deps.provider({
                          project: this.deps.projectId(),
                          release: current.release,
                          path,
                          subject: user?.id ?? null,
                          operation: op,
                          input: operation.input,
                        }, (reserved, charged) => {
                          trace.providerReservedCents = (trace.providerReservedCents ?? 0) + reserved;
                          if (charged !== undefined) {
                            trace.providerChargedCents = (trace.providerChargedCents ?? 0) + charged;
                            trace.providerSettledCalls = (trace.providerSettledCalls ?? 0) + 1;
                          }
                        }),
                      );
                    }
                    if (op === "shard") {
                      if (kind !== "workflow" || this.deps.anonymous()) throw new Error("Denied.");
                      storageWrite = true;
                      const message = await this.deps.shard(String((args as Input).id), operation);
                      enqueued.push(message.id);
                      return JSON.stringify(message);
                    }
                    if (op === "checkpoint") {
                      if (kind !== "workflow") throw new Error("Denied.");
                      const row = sql.exec<{ kind: string; status: string; output: string }>(
                        "SELECT kind,status,output FROM live_workflow_steps WHERE instance_id=? AND step_name=?",
                        (args as Input).id,
                        operation.name,
                      )[0];
                      if (row && row.kind !== operation.kind) throw new Error("Step changed.");
                      if (row?.status === "completed")
                        return JSON.stringify({ done: true, value: JSON.parse(row.output ?? "null") });
                      if (row?.status === "failed") return JSON.stringify({ done: true, failed: true });
                      if (stepStart) throw new Error("Only one new step can run at a time.");
                      stepStart = { name: operation.name, kind: operation.kind, time: now() };
                      return JSON.stringify({ done: false });
                    }
                    if (["schedule", "enqueue", "start"].includes(op)) {
                      if (kind === "query") throw new Error("Denied.");
                      if (
                        !sql.exec(
                          "SELECT 1 FROM _live_fn_history WHERE active=? AND anonymous=?",
                          current.release,
                          Number(this.deps.anonymous()),
                        ).length
                      )
                        throw new Error("Redeploy after claim to schedule work.");
                      const intent = this.deps.stage(operation, intents, trace) as { id: string };
                      enqueued.push(intent.id);
                      return JSON.stringify(intent);
                    }
                    if (op === "store" || op === "delete") {
                      if (kind === "query" || kind === "mutation") throw new Error("Storage writes require an action.");
                      storageWrite = true;
                    }
                    if (op === "generateUploadUrl" && kind === "query")
                      throw new Error("Upload URLs require a mutation.");
                    const response = JSON.stringify(await this.deps.storage(operation, baseUrl, user));
                    bounded(response, 384 * 1024, "storage response");
                    return response;
                  } catch {
                    failed = true;
                    queuedCompute?.abort();
                    throw new Error("Storage operation failed.");
                  }
                },
              ),
            );
            if (pendingCompute) throw new LiveError("invalid", "Await compute calls before returning from an action.");
            if (failed && !(kind === "workflow" && JSON.parse(result)?.value?.pending?.retry))
              throw new Error("Database operation failed.");
          } catch (err) {
            check();
            if (sessionAuthError) throw sessionAuthError;
            if (computeError) throw computeError;
            if (err instanceof LiveError) throw err;
            // A conflicting write can change an intermediate read and cause the
            // application to throw before we reach the normal revision check.
            if (!storageWrite && this.isReadConflict(revision, db, batchRead)) {
              lastConflictLockKeys = extractLockKeys(db.dependencies, db.reads);
              continue;
            }
            if (isBrandAppError(err)) {
              throw toAppLiveError(err, current.env);
            }
            // Application exceptions can contain secrets. Do not return their messages to callers.
            throw new LiveError("invalid", "Function failed. Check arguments, permissions and deployment.");
          } finally {
            active = false;
            queuedCompute?.abort();
          }
          check();
          if (grantedKey && !grantedKey(this.deps.context()))
            throw new LiveError("unauthorized", "Session access changed. Authenticate again.", 401);
          const replay = receipt();
          if (replay) return replay;
          if ((!pure || split) && this.isReadConflict(revision, db, batchRead)) {
            if (storageWrite)
              throw new LiveError("conflict", "Database changed during action. External effects may have completed.");
            lastConflictLockKeys = extractLockKeys(db.dependencies, db.reads);
            continue;
          }
          if (inlineSession && room) {
            // Only this authenticated invocation can stage a private frame.
            // Keep the normal caps for both halves, including logical writes.
            bounded(result, maxPayload + 100 * 1024, "session result");
            const boundary = result.indexOf("\n");
            if (boundary >= 0) {
              if (++trace.storageCalls > MAX_STORAGE_CALLS)
                throw new LiveError("limit_exceeded", "Session write limit exceeded.");
              try {
                const update = JSON.parse(result.slice(boundary + 1));
                if (update.waitMs !== undefined) {
                  if (!room.batch || update.data !== null) throw Error("Invalid batch approval.");
                  batchApproval = { waitMs: update.waitMs, until: update.until };
                }
                room.stage(update.data, update.until, user?.id);
              } catch {
                throw new LiveError("invalid", "Invalid session update.");
              }
              result = result.slice(0, boundary);
            }
          }
          bounded(result, maxPayload, "function result");
          const parsed = JSON.parse(result);
          if (parsed && typeof parsed === "object" && Object.hasOwn(parsed, "appError") && parsed.appError && typeof parsed.appError === "object") {
            throw toAppLiveError(parsed.appError as { message?: unknown; code?: unknown; data?: unknown }, current.env);
          }
          if (!parsed || !Object.hasOwn(parsed, "value")) throw new LiveError("invalid", "Malformed function result.");
          if (kind === "query") {
            const tables = [...db.reads];
            const tableSeq = Object.fromEntries(
              tables.map((table) => [table, cursors.get(table) ?? this.deps.latestSeq("__fn:dirty:" + table)]),
            );
            const dependencies = db.dependencies;
            let preSerialized: { valueJson: string; tablesJson: string } | undefined;
            if (
              queryCacheKey !== undefined &&
              pure &&
              !split &&
              parsed.cacheable === true &&
              trace.storageCalls === 0 &&
              generation === this.generation &&
              !this.dependenciesInvalidatedSince(revision, dependencies)
            ) {
              this.deterministicPaths.add(path);
              const valueJson = JSON.stringify(parsed.value);
              const entry = this.queryCache.put(queryCacheKey, parsed.value, valueJson, tables, dependencies);
              preSerialized = { valueJson: entry.valueJson, tablesJson: entry.tablesJson };
              finishFlight(entry);
            } else {
              finishFlight(null);
            }
            return {
              value: parsed.value,
              tables,
              tableSeq,
              dependencies,
              ...(preSerialized ? { _preSerialized: preSerialized } : {}),
            };
          }
          // Older bundles could catch an exception and return success without
          // checkpointing the open step. Never commit its partial effects.
          if (kind === "workflow" && stepStart && !parsed.value?.pending)
            throw new LiveError("invalid", "Workflow step did not checkpoint. Rebuild the workflow bundle.");
          // Only the retry checkpoint may survive a failed step. Local mutations
          // and staged deliveries belong to this attempt and must be discarded.
          if (kind === "workflow" && parsed.value?.pending?.retry) {
            db.writes.length = 0;
            intents.length = 0;
            enqueued.length = 0;
          }
          // Concurrent commands can both have read the same in-memory
          // revision without touching a DB row. Retry against the winner.
          if (room && !room.ready(now())) {
            lastConflictLockKeys = ["room:" + room.key];
            continue;
          }
          if (verifying) {
            if (!verifiedKeys || !signedSubmission || db.writes.length || intents.length || enqueued.length || acknowledge)
              throw new LiveError("invalid", "Signed settlement requires one packet and no other effects.");
            measure();
            db = undefined;
            return this.batches().submitSigned({
              revision, dependencies: session.dependencies, argumentBytes: serialized.length * 2, trace,
            }, (args as Input).group, signedSubmission, verifiedKeys.deadlines, verifiedKeys.current);
          }
          if (room?.batch) {
            if (!user || db.writes.length || intents.length || enqueued.length || acknowledge || key)
              throw new LiveError("invalid", "Batch approvals cannot include other effects.");
            if (batchApproval) {
              // Return the promise directly. The isolate slot and retry locks
              // must be released while this response waits for the checkpoint.
              measure();
              db = undefined;
              return this.batches().submit({
                room, actor: user.id, ...batchApproval, value: parsed.value, revision,
                dependencies: session.dependencies, argumentBytes: serialized.length * 2, trace,
              });
            }
          }
          // A key grant or speculative frame with no durable effects needs no SQLite
          // transaction. All authorization, dependency and generation checks
          // above still apply. Publish in this same synchronous turn.
          if ((room || grantedKey) && !db.writes.length && !intents.length && !enqueued.length && !acknowledge && !key) {
            room?.commit();
            return { value: parsed.value, invalidatedTables: [] };
          }
          const commitSeq = this.deps.commit(db, () => {
            // The delivery row itself is the durable receipt. A lost lease aborts
            // all writes, including any new work this delivery attempted to stage.
            acknowledge?.(parsed.value);
            for (const save of intents) save();
            if (kind === "workflow" && parsed.value?.pending) {
              const pending = parsed.value.pending;
              if (!stepStart || pending.name !== stepStart.name || pending.kind !== stepStart.kind)
                throw new LiveError("invalid", "Missing workflow checkpoint.");
              this.deps.checkpoint(String((args as Input).id), pending, stepStart.time);
            }
            if (!key) return;
            sql.exec(
              "DELETE FROM _live_fn_receipts WHERE key IN (SELECT key FROM _live_fn_receipts WHERE expires <= ? LIMIT 100)",
              now(),
            );
            sql.exec(
              "INSERT OR REPLACE INTO _live_fn_receipts (key, fingerprint, result, expires) VALUES (?, ?, ?, ?)",
              key,
              fingerprint,
              result,
              now() + 86_400_000,
            );
          });
          room?.commit();
          trace.rowsWritten = db.rowsWritten;
          if (enqueued.length) trace.enqueuedIds = enqueued;
          if (intents.length) {
            await this.deps.syncAlarm();
          }
          return { value: parsed.value, invalidatedTables: [...new Set(db.writes.map((w) => w.table.name))], commitSeq };
        } finally {
          releaseLocks?.();
        }
      }
      throw new LiveError("conflict", "Concurrent application updates, please retry.");
    } finally {
      finishFlight(null);
      measure();
      if (admitted) this.slots.release(roomKey);
    }
  }

  private runFastPlan(
    plan: FastPlan,
    validatedArgs: Record<string, unknown>,
    snapshot: SchemaSnapshot,
    current: { release: string; vars: string; env: Record<string, string> },
    maxPayload: number,
    trace: FunctionTrace,
    queryCacheKey: string | undefined,
    path: string,
    acknowledge?: (value: unknown) => void,
    idempotencyKey?: string,
    idempotencyFingerprint?: string,
  ) {
    // 1. Evaluate guards before touching database
    if (plan.guards) {
      for (let i = 0; i < plan.guards.length; i++) {
        const g = plan.guards[i]!;
        const actual = validatedArgs[g.arg];
        const expected = g.kind === "argEq" ? g.literal : current.env[g.envKey];
        if (actual !== expected) {
          if (g.errorKind === "appError") {
            throw toAppLiveError({ message: g.errorMessage, code: g.errorCode }, current.env);
          }
          throw new LiveError("invalid", "Function failed. Check arguments, permissions and deployment.");
        }
      }
    }

    if (plan.kind === "query") {
      const db = new FunctionDatabase(
        this.deps.sql,
        this.deps.read,
        snapshot,
        false,
        maxPayload,
        this.deps.search,
        this.cache,
      );
      const range: IndexRangeOp[] = [];
      if (plan.clauses) {
        for (let i = 0; i < plan.clauses.length; i++) {
          const c = plan.clauses[i]!;
          const v = resolveFastValue(c.value, validatedArgs);
          if (v === undefined) return null;
          range.push({ op: c.op, field: c.field, value: v });
        }
      }
      let where: Record<string, unknown> | undefined;
      if (plan.where) {
        where = {};
        for (const [k, ref] of Object.entries(plan.where)) {
          const v = resolveFastValue(ref, validatedArgs);
          if (v === undefined) return null;
          where[k] = v;
        }
      }

      let resolvedLimit: number | undefined;
      if (plan.terminal === "take") {
        const rawLim = plan.limit ? resolveFastValue(plan.limit, validatedArgs) : undefined;
        if (typeof rawLim !== "number" || !Number.isInteger(rawLim) || rawLim < 0 || rawLim > MAX_FAST_COLLECT_ROWS) {
          return null;
        }
        resolvedLimit = rawLim;
      }

      let rawResult: unknown;
      try {
        if (plan.terminal === "count") {
          const cnt = db.exec({
            op: "count",
            table: plan.table,
            ...(plan.index !== undefined ? { index: plan.index } : {}),
            ...(range.length > 0 ? { range } : {}),
            ...(where ? { where } : {}),
          }) as number;
          if (plan.countFromCollect && cnt > MAX_FAST_COLLECT_ROWS) {
            return null; // Let isolate enforce exact collect() overflow behavior
          }
          rawResult = cnt;
        } else {
          const tableSpecForProj = snapshot.tables.find((t) => t.name === plan.table);
          let selectColumns: string[] | undefined;
          if (tableSpecForProj) {
            if ((plan.terminal === "first" || plan.terminal === "unique") && plan.fieldExtract) {
              if (hasColumn(tableSpecForProj, plan.fieldExtract.field)) {
                selectColumns = [plan.fieldExtract.field];
              }
            } else if (
              plan.terminal !== "first" &&
              plan.terminal !== "unique" &&
              plan.projection &&
              plan.projection.length > 0 &&
              plan.projection.every((pf) => hasColumn(tableSpecForProj, pf.sourceField))
            ) {
              selectColumns = [...new Set(plan.projection.map((pf) => pf.sourceField))];
            }
          }
          const readLimit =
            plan.terminal === "first"
              ? 1
              : plan.terminal === "unique"
                ? 2
                : plan.terminal === "take"
                  ? resolvedLimit
                  : undefined;
          const rows = db.exec({
            op: "read",
            table: plan.table,
            ...(plan.index !== undefined ? { index: plan.index } : {}),
            ...(range.length > 0 ? { range } : {}),
            ...(where ? { where } : {}),
            ...(plan.order ? { order: plan.order } : {}),
            ...(plan.orderField ? { field: plan.orderField } : {}),
            ...(readLimit !== undefined ? { limit: readLimit } : {}),
            ...(selectColumns ? { columns: selectColumns } : {}),
          }) as Array<Record<string, unknown>>;

          if (plan.terminal === "unique") {
            if (rows.length > 1) {
              throw new LiveError("invalid", "Function failed. Check arguments, permissions and deployment.");
            }
            const firstRow = rows[0] ?? null;
            rawResult = applyFieldExtract(firstRow, plan.fieldExtract);
          } else if (plan.terminal === "first") {
            const firstRow = rows[0] ?? null;
            rawResult = applyFieldExtract(firstRow, plan.fieldExtract);
          } else if (plan.projection) {
            const proj = plan.projection;
            const mapped = new Array<Record<string, unknown>>(rows.length);
            for (let i = 0; i < rows.length; i++) {
              const r = rows[i]!;
              const obj: Record<string, unknown> = {};
              for (let p = 0; p < proj.length; p++) {
                const pf = proj[p]!;
                obj[pf.outKey] = r[pf.sourceField];
              }
              mapped[i] = obj;
            }
            rawResult = mapped;
          } else {
            rawResult = rows;
          }
        }
      } catch (err) {
        if (err instanceof LiveError && err.message === "Function failed. Check arguments, permissions and deployment.") {
          throw err;
        }
        return null; // Clean fallback to isolate on any unexpected DB/schema error
      }

      const finalValue = rawResult === undefined ? null : rawResult;
      const valueJson = JSON.stringify(finalValue);
      bounded(valueJson, maxPayload, "function result");

      trace.sqlStatements += db.sqlStatements;
      trace.rowsRead += db.rowsRead;
      trace.retries = 0;
      const tables = [...db.reads];
      trace.readTables = tables;
      const tableSeq = Object.fromEntries(
        tables.map((table) => [table, this.deps.latestSeq("__fn:dirty:" + table)]),
      );
      const dependencies = db.dependencies;

      const deltaClauses: IndexRangeOp[] = [...range];
      if (where) {
        for (const [field, value] of Object.entries(where)) {
          deltaClauses.push({ op: "eq", field, value });
        }
      }
      const tableSpec = snapshot.tables.find((t) => t.name === plan.table);
      const indexSpec = plan.index ? tableSpec?.indexes.find((idx) => idx.name === plan.index) : undefined;
      const eqFields = new Set(deltaClauses.filter((c) => c.op === "eq").map((c) => c.field));
      // Mirror FunctionDatabase SQLite ORDER BY fields exactly so single-column index
      // equality queries (e.g. by_room with eq("room", x)) sort by `_creationTime` rather
      // than the constant equality column `room`.
      const sqliteOrderFields: string[] = plan.orderField
        ? [plan.orderField]
        : indexSpec
          ? [
              ...new Set(
                indexSpec.fields.length === 1 && indexSpec.fields[0] === "_id"
                  ? ["_id"]
                  : [...indexSpec.fields, "_creationTime"],
              ),
            ]
          : ["_creationTime"];
      const remainingOrderFields = sqliteOrderFields.filter((f) => !eqFields.has(f));
      const remainingUserOrderFields = remainingOrderFields.filter((f) => f !== "_creationTime" && f !== "_id");
      let effectiveOrderField: string | undefined;
      let deterministicOrder = true;
      if (plan.orderField) {
        effectiveOrderField = plan.orderField;
      } else if (remainingUserOrderFields.length === 0) {
        effectiveOrderField = remainingOrderFields[0] ?? "_id";
      } else if (remainingUserOrderFields.length === 1) {
        effectiveOrderField = remainingUserOrderFields[0]!;
      } else {
        // Multi-column non-constant index suffix cannot be deterministically ordered by a single field.
        deterministicOrder = false;
      }
      const orderDirection: "asc" | "desc" = plan.order ?? "asc";
      const isIdentityProjection =
        !plan.projection || plan.projection.every((pf) => pf.outKey === pf.sourceField);
      const projectionNames =
        plan.projection && isIdentityProjection ? plan.projection.map((pf) => pf.sourceField) : undefined;
      const hasRowId = !projectionNames || projectionNames.includes("_id");
      const hasOrderField =
        !projectionNames || (effectiveOrderField !== undefined && projectionNames.includes(effectiveOrderField));
      const eligible =
        (plan.terminal === "take" || plan.terminal === "collect") &&
        deterministicOrder &&
        isIdentityProjection &&
        hasRowId &&
        hasOrderField &&
        !plan.fieldExtract;
      const deltaSpec: FastQueryDeltaSpec = {
        table: plan.table,
        ...(plan.index !== undefined ? { index: plan.index } : {}),
        clauses: deltaClauses,
        ...(effectiveOrderField !== undefined ? { order: { field: effectiveOrderField, dir: orderDirection } } : {}),
        orderDirection,
        ...(plan.orderField !== undefined ? { orderField: plan.orderField } : {}),
        terminal: plan.terminal,
        ...(resolvedLimit !== undefined ? { limit: resolvedLimit } : {}),
        ...(projectionNames ? { projection: projectionNames } : {}),
        ...(plan.projection ? { projectionFields: plan.projection } : {}),
        ...(tableSpec ? { columns: tableSpec.columns } : {}),
        eligible,
      };

      let preSerialized: { valueJson: string; tablesJson: string };
      if (queryCacheKey !== undefined) {
        this.deterministicPaths.add(path);
        const entry = this.queryCache.put(queryCacheKey, finalValue, valueJson, tables, dependencies, deltaSpec, true);
        preSerialized = { valueJson: entry.valueJson, tablesJson: entry.tablesJson };
      } else {
        preSerialized = { valueJson, tablesJson: JSON.stringify(tables) };
      }

      return {
        value: finalValue,
        tables,
        tableSeq,
        dependencies,
        deltaSpec,
        principalIndependent: true,
        _preSerialized: preSerialized,
      };
    }

    // Mutation fast path: runs synchronously in a single JS turn -> ZERO OCC conflicts!
    const tableSpec = snapshot.tables.find((t) => t.name === plan.table);
    if (!tableSpec) return null;
    const db = new FunctionDatabase(
      this.deps.sql,
      this.deps.read,
      snapshot,
      true,
      maxPayload,
      this.deps.search,
    );

    let rawReturn: unknown;
    let explicitError = false;
    const rejectInvalidMutation = (): never => {
      explicitError = true;
      throw new LiveError("invalid", "Function failed. Check arguments, permissions and deployment.");
    };
    try {
      if (plan.op === "insert") {
        const doc: Record<string, unknown> = {};
        let explicitId: string | undefined;
        for (const [k, ref] of Object.entries(plan.fields)) {
          const val = resolveFastValue(ref, validatedArgs);
          if (k === "_id") {
            if (typeof val !== "string" || !val) rejectInvalidMutation();
            explicitId = val as string;
          } else if (val !== undefined) {
            doc[k] = val;
          }
        }
        let validatedDoc: Record<string, unknown>;
        try {
          validatedDoc = validateInsertDoc(tableSpec, doc);
        } catch {
          rejectInvalidMutation();
        }
        const insertedId = db.exec({
          op: "insert",
          table: plan.table,
          ...(explicitId !== undefined ? { id: explicitId } : {}),
          value: validatedDoc!,
        }) as string;
        if (plan.returnValue.kind === "object") {
          const out: Record<string, unknown> = {};
          for (const [k, ref] of Object.entries(plan.returnValue.fields)) {
            const v = resolveFastValue(ref, validatedArgs, insertedId);
            if (v !== undefined) out[k] = v;
          }
          rawReturn = out;
        } else {
          rawReturn = resolveFastValue(plan.returnValue, validatedArgs, insertedId);
        }
      } else {
        // op === "rmw_patch"
        const lookupReq: Record<string, unknown> = { op: "read", table: plan.table, limit: 1 };
        if (plan.lookup.kind === "get") {
          const id = resolveFastValue(plan.lookup.id, validatedArgs);
          if (typeof id !== "string" || !id) return null;
          lookupReq.where = { _id: id };
        } else {
          if (plan.lookup.index !== undefined) lookupReq.index = plan.lookup.index;
          if (plan.lookup.clauses) {
            const range: IndexRangeOp[] = [];
            for (const c of plan.lookup.clauses) {
              const v = resolveFastValue(c.value, validatedArgs);
              if (v === undefined) return null;
              range.push({ op: c.op, field: c.field, value: v });
            }
            lookupReq.range = range;
          }
          if (plan.lookup.where) {
            const w: Record<string, unknown> = {};
            for (const [k, ref] of Object.entries(plan.lookup.where)) {
              const v = resolveFastValue(ref, validatedArgs);
              if (v === undefined) return null;
              w[k] = v;
            }
            lookupReq.where = w;
          }
        }
        const rows = db.exec(lookupReq) as Array<Record<string, unknown>>;
        const row = rows[0] ?? null;
        if (!row) {
          if (plan.onMissing.kind === "throw") {
            explicitError = true;
            if (plan.onMissing.errorKind === "appError") {
              throw toAppLiveError(
                { message: plan.onMissing.errorMessage, code: plan.onMissing.errorCode },
                current.env,
              );
            }
            throw new LiveError("invalid", "Function failed. Check arguments, permissions and deployment.");
          } else if (plan.onMissing.kind === "returnNull") {
            rawReturn = null;
          } else {
            const doc: Record<string, unknown> = {};
            let explicitId: string | undefined;
            for (const [k, ref] of Object.entries(plan.onMissing.fields)) {
              const val = resolveFastValue(ref, validatedArgs);
              if (k === "_id") {
                if (typeof val !== "string" || !val) rejectInvalidMutation();
                explicitId = val as string;
              } else if (val !== undefined) {
                doc[k] = val;
              }
            }
            let validatedDoc: Record<string, unknown>;
            try {
              validatedDoc = validateInsertDoc(tableSpec, doc);
            } catch {
              rejectInvalidMutation();
            }
            const insertedId = db.exec({
              op: "insert",
              table: plan.table,
              ...(explicitId !== undefined ? { id: explicitId } : {}),
              value: validatedDoc!,
            }) as string;
            rawReturn = resolveFastValue(plan.onMissing.returnValue, validatedArgs, insertedId);
          }
        } else {
          const patchValues: Record<string, unknown> = {};
          for (const [k, patchOp] of Object.entries(plan.patches)) {
            if (patchOp.kind === "set") {
              patchValues[k] = resolveFastValue(patchOp.value, validatedArgs);
            } else {
              const cur = row[patchOp.field];
              const delta = resolveFastValue(patchOp.delta, validatedArgs);
              if (typeof cur !== "number" || typeof delta !== "number" || !Number.isFinite(cur + delta)) {
                return null;
              }
              patchValues[k] = cur + delta;
            }
          }
          let validatedFields: Record<string, unknown>;
          try {
            validatedFields = validatePatchDoc(tableSpec, row, patchValues);
          } catch {
            rejectInvalidMutation();
          }
          db.exec({
            op: "patch",
            table: plan.table,
            id: String(row._id),
            patch: patchValues,
            value: validatedFields!,
          });
          const postRow: Record<string, unknown> = {
            _id: row._id,
            _creationTime: row._creationTime,
            ...validatedFields!,
          };
          const resolveRmw = (
            r: FastValueRef | { kind: "rowField"; field: string } | { kind: "preRowField"; field: string },
          ): unknown =>
            r.kind === "preRowField"
              ? row[r.field]
              : r.kind === "rowField"
                ? postRow[r.field]
                : resolveFastValue(r, validatedArgs);
          if (plan.returnValue.kind === "object") {
            const out: Record<string, unknown> = {};
            for (const [k, r] of Object.entries(plan.returnValue.fields)) {
              const v = resolveRmw(r);
              if (v !== undefined) out[k] = v;
            }
            rawReturn = out;
          } else {
            rawReturn = resolveRmw(plan.returnValue);
          }
        }
      }
    } catch (err) {
      if (explicitError && err instanceof LiveError) throw err;
      return null;
    }

    const finalValue = rawReturn === undefined ? null : rawReturn;
    const resultJson = JSON.stringify({ value: finalValue });
    bounded(resultJson, maxPayload, "function result");

    const commitSeq = this.deps.commit(db, () => {
      acknowledge?.(finalValue);
      if (!idempotencyKey) return;
      this.deps.sql.exec(
        "DELETE FROM _live_fn_receipts WHERE key IN (SELECT key FROM _live_fn_receipts WHERE expires <= ? LIMIT 100)",
        this.deps.now(),
      );
      this.deps.sql.exec(
        "INSERT OR REPLACE INTO _live_fn_receipts (key, fingerprint, result, expires) VALUES (?, ?, ?, ?)",
        idempotencyKey,
        idempotencyFingerprint,
        resultJson,
        this.deps.now() + 86_400_000,
      );
    });

    trace.sqlStatements += db.sqlStatements;
    trace.rowsRead += db.rowsRead;
    trace.rowsWritten = db.rowsWritten;
    trace.readTables = [...db.reads];
    trace.writtenTables = [...new Set(db.writes.map((w) => w.table.name))];
    trace.retries = 0;

    return {
      value: finalValue,
      invalidatedTables: trace.writtenTables,
      commitSeq,
    };
  }
}

// ---------------------------------------------------------------------------
// FastPlan runtime validation & value resolution helpers
// ---------------------------------------------------------------------------

function isValidFastPlan(value: unknown): value is FastPlan {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const obj = value as Record<string, unknown>;
  if (typeof obj.table !== "string" || !obj.table) return false;
  if (!obj.args || typeof obj.args !== "object" || Array.isArray(obj.args)) return false;
  if (obj.kind === "query") {
    return (
      obj.terminal === "take" ||
      obj.terminal === "first" ||
      obj.terminal === "collect" ||
      obj.terminal === "count" ||
      obj.terminal === "unique"
    );
  }
  if (obj.kind === "mutation") {
    return obj.op === "insert" || obj.op === "rmw_patch";
  }
  return false;
}

function validateFastArgs(
  specs: Record<string, FastArgSpec>,
  rawArgs: unknown,
): Record<string, unknown> | null {
  if (!rawArgs || typeof rawArgs !== "object" || Array.isArray(rawArgs)) return null;
  const input = rawArgs as Record<string, unknown>;
  const out: Record<string, unknown> = {};
  for (const [key, spec] of Object.entries(specs)) {
    const val = Object.hasOwn(input, key) ? input[key] : undefined;
    if (val === undefined) {
      if (spec.optional) continue;
      return null;
    }
    switch (spec.type) {
      case "string":
        if (typeof val !== "string") return null;
        break;
      case "id":
        if (typeof val !== "string" || val.length === 0) return null;
        break;
      case "number":
        if (typeof val !== "number" || !Number.isFinite(val)) return null;
        break;
      case "integer":
        if (typeof val !== "number" || !Number.isSafeInteger(val)) return null;
        break;
      case "boolean":
        if (typeof val !== "boolean") return null;
        break;
      default:
        return null;
    }
    out[key] = val;
  }
  return out;
}

function hasColumn(table: SchemaTableSpec, name: string): boolean {
  return name === "_id" || name === "_creationTime" || table.columns.some((c) => c.name === name);
}

function canRunFastPlan(plan: FastPlan, snapshot: SchemaSnapshot): boolean {
  const table = snapshot.tables.find((t) => t.name === plan.table);
  if (!table) return false;
  if (plan.kind === "query") {
    if (plan.index !== undefined && !table.indexes.some((idx) => idx.name === plan.index)) return false;
    if (plan.clauses && !plan.clauses.every((c) => hasColumn(table, c.field))) return false;
    if (plan.where && !Object.keys(plan.where).every((k) => hasColumn(table, k))) return false;
    if (plan.orderField !== undefined && !hasColumn(table, plan.orderField)) return false;
    return true;
  }
  if (plan.op === "insert") {
    return Object.keys(plan.fields).every((k) => k === "_id" || table.columns.some((c) => c.name === k));
  }
  // rmw_patch
  const lookup = plan.lookup;
  if (lookup.kind === "indexFirst") {
    if (lookup.index !== undefined && !table.indexes.some((idx) => idx.name === lookup.index)) return false;
    if (lookup.clauses && !lookup.clauses.every((c) => hasColumn(table, c.field))) return false;
    if (lookup.where && !Object.keys(lookup.where).every((k) => hasColumn(table, k))) return false;
  }
  if (!Object.keys(plan.patches).every((k) => table.columns.some((c) => c.name === k))) return false;
  return true;
}

function resolveFastValue(
  ref: FastValueRef,
  args: Record<string, unknown>,
  insertedId?: string,
): unknown {
  if (ref.kind === "literal") return ref.value;
  if (ref.kind === "id") return insertedId;
  const val = args[ref.name];
  if (val === undefined) return ref.defaultValue;
  return val;
}

function applyFieldExtract(
  row: Record<string, unknown> | null,
  extract?: { field: string; defaultValue: string | number | boolean | null; mode?: "nullish" | "rowExists" },
): unknown {
  if (!extract) return row;
  if (row === null) return extract.defaultValue;
  const v = row[extract.field];
  if (extract.mode === "rowExists") {
    return v === undefined ? null : v;
  }
  return v === undefined || v === null ? extract.defaultValue : v;
}
