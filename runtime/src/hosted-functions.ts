import type { CapabilityRequest } from "./capabilities";
import { sha256Hex } from "./auth";
import { InvocationSlots } from "./invocation-slots";
import { FunctionDatabase, ReadCache, type SearchOperations } from "./function-db";
import type { LiveSql } from "./hub-core";
import type { SchemaSnapshot } from "./schema-sql";
import { LiveError, type LiveUser } from "./types";

type Input = Record<string, unknown>;
type Handler = [string, string, string];
export interface FunctionTrace {
  traceId: string;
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
  describe(): Promise<string>;
  run(
    input: Input,
    database: (request: string) => string,
    storage: (request: string) => Promise<string>,
  ): Promise<string>;
}

interface Dependencies {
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
  if (typeof value !== "string" || !value || value.length > size || new TextEncoder().encode(value).length > size) {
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
      result.push([entry.path, kind, entry.visibility]);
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
  // A DO is the single writer for its SQLite store. Never hold a transaction or
  // a concurrency lock across an RPC. If data changed during a read, rerun the
  // isolated, network-disabled handler before committing its staged writes.
  private revision = 0;
  private generation = 0;
  private readonly slots = new InvocationSlots();
  private readonly cache = new ReadCache();

  constructor(private readonly deps: Dependencies) {}

  changed(replaced = false) {
    this.revision++;
    this.cache.clear();
    if (replaced) this.generation++;
  }

  init() {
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
    this.deps.sql.exec(`CREATE TABLE IF NOT EXISTS _live_fn_receipts (
      key TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, result TEXT NOT NULL, expires INTEGER NOT NULL
    )`);
    this.deps.sql.exec("CREATE INDEX IF NOT EXISTS _live_fn_expiry ON _live_fn_receipts(expires)");
  }

  private isolate(release: string, source?: string): Isolate {
    const { loader, sql } = this.deps;
    if (!loader || !sql.transactionSync) throw new LiveError("unavailable", "Hosted execution is unavailable.");
    // Cache identity is platform-issued, tenant-specific and independent of
    // the display version. Even the same app version gets a new isolate on redeploy.
    this.deps.onIsolate?.(release);
    return loader
      .get(this.deps.projectId() + ":" + release, () => {
        const code =
          source ??
          sql.exec<{ source: string }>("SELECT source FROM _live_fn_code WHERE release = ?", release)[0]?.source;
        if (!code) throw new LiveError("conflict", "Deployment changed.");
        return {
          compatibilityDate: "2026-08-01",
          limits: { cpuMs: 50, subRequests: 110 },
          mainModule: "handlers.js",
          modules: { "handlers.js": code },
          globalOutbound: null,
        };
      })
      .getEntrypoint() as unknown as Isolate;
  }

  private schema() {
    const raw =
      this.deps.sql.exec<{ snapshot_json: string }>(
        "SELECT snapshot_json FROM _live_app_schema WHERE id=1",
      )[0]?.snapshot_json ?? "";
    return raw ? JSON.stringify(JSON.parse(raw).tables) : "";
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
    const describe = (m: Input | null) =>
      m ? handlers(m).map(([path, kind, visibility]) => ({ path, kind, visibility })) : [];
    return {
      release: active?.release ?? null,
      version: manifest?.version ?? null,
      keys: Object.keys(JSON.parse(active?.vars ?? "{}")).sort(),
      handlers: active ? describe(manifest) : [],
      previous: history?.previous
        ? {
            version: history.previous,
            compatible: history.schema_json === this.schema(),
            handlers: describe(JSON.parse(history.manifest)),
          }
        : null,
    };
  }

  async rollback(expected: unknown) {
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
    });
  }

  async deploy(input: Input) {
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
  ) {
    const { sql, now } = this.deps;
    const generation = this.generation;
    if (body.expectedSubject !== undefined && body.expectedSubject !== (user?.id ?? null)) {
      throw new LiveError("unauthorized", "Queued function belongs to a different session.");
    }
    const path = body.path;
    bounded(path, 256, "function path");
    const manifest = this.deps.manifest();
    if (body.expectedVersion !== undefined && body.expectedVersion !== manifest?.version)
      throw new LiveError("conflict", "Deployment changed. Reload functions.");
    const entry = manifest && handlers(manifest).find(([name, type]) => name === path && type === kind);
    if (!(kind === "query" && path === "@snapshot") && (!entry || (!server && entry[2] !== "public")))
      throw new LiveError("not_found", "Function not found.");
    const current = sql.exec<{ release: string; vars: string }>(
      "SELECT release, vars FROM _live_fn_code WHERE id = 1",
    )[0];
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
    const wait = this.slots.acquire(
      (serialized.length + current.vars.length) * 2,
      kind === "query" || kind === "mutation",
    );
    let db: FunctionDatabase | undefined;
    const measure = () => {
      if (!db) return;
      trace.sqlStatements += db.sqlStatements;
      trace.rowsRead += db.rowsRead;
      trace.readTables = [...db.reads];
      trace.writtenTables = [...new Set(db.writes.map((w) => w.table.name))];
    };
    try {
      if (wait) {
        await wait;
        check();
        const replay = receipt();
        if (replay) return replay;
      }
      const input = { kind, path, args, user, server, env: JSON.parse(current.vars) };
      const schema = sql.exec<{ snapshot_json: string }>("SELECT snapshot_json FROM _live_app_schema WHERE id = 1")[0];
      const snapshot: SchemaSnapshot = schema ? JSON.parse(schema.snapshot_json) : { tables: [], version: 0 };
      for (let attempt = 0; attempt < 4; attempt++) {
        this.deps.charge("attempts");
        trace.retries = attempt;
        measure();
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
        let storageWrite = false;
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
                  if (op === "checkpoint" ? ++checkpoints > 65 : ++trace.storageCalls > 8)
                    throw new Error("Capability exhausted.");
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
                  throw new Error("Storage operation failed.");
                }
              },
            ),
          );
          if (failed && !(kind === "workflow" && JSON.parse(result)?.value?.pending?.retry))
            throw new Error("Database operation failed.");
        } catch (err) {
          check();
          if (err instanceof LiveError) throw err;
          // A conflicting write can change an intermediate read and cause the
          // application to throw before we reach the normal revision check.
          if (revision !== this.revision && db.reads.size && !storageWrite) continue;
          // Application exceptions can contain secrets. Do not return their messages to callers.
          throw new LiveError("invalid", "Function failed. Check arguments, permissions and deployment.");
        } finally {
          active = false;
        }
        check();
        const replay = receipt();
        if (replay) return replay;
        if (revision !== this.revision && db.reads.size && (!pure || split)) {
          if (storageWrite)
            throw new LiveError("conflict", "Database changed during action. External effects may have completed.");
          continue;
        }
        bounded(result, maxPayload, "function result");
        const parsed = JSON.parse(result);
        if (!parsed || !Object.hasOwn(parsed, "value")) throw new LiveError("invalid", "Malformed function result.");
        if (kind === "query") {
          const tables = [...db.reads];
          const tableSeq = Object.fromEntries(
            tables.map((table) => [table, cursors.get(table) ?? this.deps.latestSeq("__fn:dirty:" + table)]),
          );
          return { value: parsed.value, tables, tableSeq };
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
        trace.rowsWritten = db.writes.length;
        if (enqueued.length) trace.enqueuedIds = enqueued;
        if (intents.length) {
          await this.deps.syncAlarm();
        }
        return { value: parsed.value, invalidatedTables: [...new Set(db.writes.map((w) => w.table.name))], commitSeq };
      }
      throw new LiveError("conflict", "Concurrent application updates, please retry.");
    } finally {
      measure();
      this.slots.release();
    }
  }
}
