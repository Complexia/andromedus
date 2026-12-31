// Compute runs in a separate Dynamic Worker, outside database transactions.
// The global hub owns admission, job leases and results. Guest code receives
// only plain inputs and a bounded progress callback.
import { ComputeQueue } from "./compute-queue";
import { sha256Hex } from "./auth";
import type { LiveSql } from "./hub-core";
import { LiveError, type LiveHubRuntimeContext, type LiveUser } from "./types";

type Input = Record<string, unknown>;
type Target = {
  release: string;
  cpuMs: number;
  run(args: unknown, userId: string | null, progress: (percent: number) => Promise<void>): Promise<string>;
};
interface Dependencies {
  sql: LiveSql;
  now(): number;
  context(): LiveHubRuntimeContext;
  assertActive(): void;
  generation(): number;
  checkStorage(bytes: number): void;
  charge(): void;
  syncAlarm(): Promise<unknown>;
  resolve(path: string, allowInternal: boolean): Target;
}

type Row = {
  id: string;
  owner: string;
  release: string;
  path: string;
  args: string;
  fingerprint: string | null;
  status: "queued" | "running" | "completed" | "failed" | "canceled";
  attempts: number;
  progress: number;
  created: number;
  updated: number;
  due: number | null;
  output: string | null;
  error: string | null;
};

const DAY = 86_400_000;
const MAX_PENDING = 64;
const RETAIN = 128;
const ATTEMPTS = 2;
const encoder = new TextEncoder();

function bytes(data: string, limit: number) {
  const size = typeof data === "string" && data.length <= limit ? encoder.encode(data).byteLength : Infinity;
  if (size > limit) throw new LiveError("payload_too_large", "Compute payload exceeds the project limit.");
  return size;
}

// A UTF-16 code unit needs at most three UTF-8 bytes. Skip the allocation
// when only checking a limit and even the upper bound fits.
function checkBytes(data: string, limit: number) {
  if (typeof data !== "string" || data.length * 3 > limit) bytes(data, limit);
}

function view(row: Row) {
  return {
    id: row.id,
    status: row.status,
    progress: row.progress,
    attempts: row.attempts,
    createdAt: row.created,
    updatedAt: row.updated,
    ...(row.output !== null && { result: JSON.parse(row.output) }),
    ...(row.error && { error: row.error }),
  };
}

function scope(ctx: LiveHubRuntimeContext) {
  // A pre-claim job must never execute under an owner's new privileges.
  return ctx.isAnonymous ? "preview" : "owner";
}

export class HostedCompute {
  private synchronous = 0;
  private waiting?: ComputeQueue;
  private draining = false;
  constructor(private readonly deps: Dependencies) {}

  init() {
    const { sql } = this.deps;
    sql.exec(`CREATE TABLE IF NOT EXISTS _live_compute_jobs (
      id TEXT PRIMARY KEY, owner TEXT NOT NULL, release TEXT NOT NULL, path TEXT NOT NULL,
      args TEXT NOT NULL, idem TEXT, fingerprint TEXT, status TEXT NOT NULL, progress INTEGER NOT NULL,
      attempts INTEGER NOT NULL, created INTEGER NOT NULL, updated INTEGER NOT NULL, due INTEGER,
      output TEXT, error TEXT, UNIQUE(owner,idem)
    )`);
    sql.exec("CREATE INDEX IF NOT EXISTS _live_compute_due ON _live_compute_jobs(due)");
    sql.exec(`CREATE TABLE IF NOT EXISTS _live_compute_budget (
      id INTEGER PRIMARY KEY CHECK(id=1), day INTEGER NOT NULL, reserved INTEGER NOT NULL,
      attempts INTEGER NOT NULL, cap INTEGER, scope TEXT NOT NULL
    )`);
  }

  nextWake() {
    return this.deps.sql.exec<{ due: number | null }>(
      `SELECT MIN(due) AS due FROM (
        SELECT MIN(due) AS due FROM _live_compute_jobs WHERE due IS NOT NULL
        UNION ALL SELECT MIN(updated)+? FROM _live_compute_jobs WHERE due IS NULL)`,
      DAY,
    )[0]?.due;
  }

  // A reservation is an upper bound, never a measurement of billable CPU.
  // Reserve synchronously before dispatch. Timeouts and retries cannot evade it.
  private usage(reserve = 0, cap?: number) {
    const { sql, now } = this.deps;
    const ctx = this.deps.context();
    const maximumDailyCpuMs = ctx.isAnonymous
      ? 60_000
      : { free: 300_000, payg: 3_600_000, pro: 7_200_000, scale: 36_000_000 }[ctx.tier ?? "free"];
    const prev = sql.exec<{ day: number; reserved: number; attempts: number; cap: number | null; scope: string }>(
      "SELECT * FROM _live_compute_budget WHERE id=1",
    )[0];
    const day = Math.max(Math.floor(now() / DAY), prev?.day ?? 0);
    if (cap !== undefined && (!Number.isSafeInteger(cap) || cap < 0 || cap > maximumDailyCpuMs))
      throw new LiveError("invalid", "Invalid daily compute budget.");
    const configured = cap ?? (prev?.scope === scope(ctx) ? prev.cap : null);
    const dailyCpuMs = Math.min(configured ?? maximumDailyCpuMs, maximumDailyCpuMs);
    const reservedCpuMs = (prev?.day === day ? prev.reserved : 0) + reserve;
    const attempts = (prev?.day === day ? prev.attempts : 0) + Number(reserve !== 0);
    if (reserve && reservedCpuMs > dailyCpuMs) throw new LiveError("limit_exceeded", "Daily compute budget exhausted.");
    if (reserve || cap !== undefined) {
      if (reserve) this.deps.charge();
      sql.exec(
        "INSERT OR REPLACE INTO _live_compute_budget(id,day,reserved,attempts,cap,scope) VALUES(1,?,?,?,?,?)",
        day,
        reservedCpuMs,
        attempts,
        configured,
        scope(ctx),
      );
    }
    return {
      day: new Date(day * DAY).toISOString().slice(0, 10),
      dailyCpuMs,
      reservedCpuMs,
      attempts,
      maximumDailyCpuMs,
    };
  }

  private get(id: unknown, owner: string) {
    if (typeof id !== "string" || id.length !== 36) throw new LiveError("invalid", "Invalid compute job ID.");
    const row = this.deps.sql.exec<Row>("SELECT * FROM _live_compute_jobs WHERE id=? AND owner=?", id, owner)[0];
    if (!row || (row.due === null && row.updated <= this.deps.now() - DAY))
      throw new LiveError("not_found", "Compute job not found.");
    return row;
  }

  // Only the hub can grant internal visibility. An action retains its caller's
  // identity and cannot use that grant to manage budgets or other users' jobs.
  async run(path: unknown, args: unknown, user: LiveUser | null, server: boolean, actionSignal?: () => AbortSignal) {
    this.deps.assertActive();
    const ctx = this.deps.context();
    if (ctx.hub !== "global") throw new LiveError("invalid", "Compute requires the global hub.");
    if (!server && !user?.id) throw new LiveError("unauthorized", "Sign in to use compute.");
    if (typeof path !== "string" || !path || path.length > 256)
      throw new LiveError("invalid", "Invalid compute path.");
    const encoded = JSON.stringify(args ?? {});
    const limit = this.payloadLimit();
    const allowInternal = server || !!actionSignal;
    let target: Target;
    let queued: { size: number; generation: number; signal?: AbortSignal } | undefined;
    if (this.synchronous < 2) {
      checkBytes(encoded, limit);
      target = this.deps.resolve(path, allowInternal);
      this.synchronous++;
    } else {
      const size = bytes(encoded, limit);
      this.waiting ??= new ComputeQueue(
        () => new LiveError("limit_exceeded", "Compute slots busy."),
        () => new LiveError("unavailable", "Compute interrupted."),
      );
      // Reject overflow before the manifest SQL read. Resolve before waiting
      // so missing or inaccessible handlers cannot take a place in the queue.
      this.waiting.checkCapacity(size);
      target = this.deps.resolve(path, allowInternal);
      queued = { size, generation: this.deps.generation(), signal: actionSignal?.() };
      await this.waiting.wait(size, queued.signal);
    }
    try {
      if (queued) {
        this.deps.assertActive();
        const current = this.deps.context();
        if (queued.signal?.aborted) throw new LiveError("unavailable", "Compute interrupted.");
        if (ctx.configVersion !== current.configVersion || ctx.signingSecret !== current.signingSecret ||
            ctx.projectId !== current.projectId || scope(ctx) !== scope(current))
          throw new LiveError("forbidden", "Project access changed.");
        if (queued.size > this.payloadLimit()) throw new LiveError("payload_too_large", "Compute payload exceeds the project limit.");
        if (queued.generation !== this.deps.generation()) throw new LiveError("conflict", "Compute deployment changed.");
      }
      const value = await this.execute(target, args ?? {}, server ? null : user!.id);
      if (this.deps.resolve(path, allowInternal).release !== target.release)
        throw new LiveError("conflict", "Compute deployment changed.");
      return value;
    } finally {
      if (!this.waiting?.grant()) this.synchronous--;
    }
  }

  async handle(body: Input, user: LiveUser | null, server: boolean) {
    const { sql, now } = this.deps;
    const ctx = this.deps.context();
    if (body?.op === "run" && body.idempotencyKey === undefined)
      return this.run(body.path, body.args, user, server);
    this.deps.assertActive();
    if (ctx.hub !== "global") throw new LiveError("invalid", "Compute requires the global hub.");
    if (!server && !user?.id) throw new LiveError("unauthorized", "Sign in to use compute.");
    if (!body || typeof body !== "object") throw new LiveError("invalid", "Missing compute operation.");
    const { op, id, path, idempotencyKey: key } = body;
    if (op === "usage" || op === "configure") {
      if (!server) throw new LiveError("forbidden", "Server key required.");
      if (op === "usage") return this.usage();
      if (typeof body.dailyCpuMs !== "number") throw new LiveError("invalid", "Missing daily compute budget.");
      return this.usage(0, body.dailyCpuMs);
    }
    const userId = server ? null : user!.id;
    const owner = JSON.stringify([scope(ctx), userId]);
    if (op === "get" || op === "cancel") {
      if (op === "cancel") {
        this.get(id, owner);
        sql.exec(
          `UPDATE _live_compute_jobs SET status='canceled',due=NULL,args='',updated=?
          WHERE id=? AND owner=? AND due IS NOT NULL`,
          now(),
          id,
          owner,
        );
      }
      return view(this.get(id, owner));
    }
    if (op !== "start" || typeof path !== "string" || !path || path.length > 256)
      throw new LiveError("invalid", "Invalid compute operation or path.");
    if (key !== undefined && (typeof key !== "string" || !key.trim() || key.length > 128))
      throw new LiveError("invalid", "Invalid compute idempotency key.");
    const args = JSON.stringify(body.args ?? {});
    const size = bytes(args, this.payloadLimit());
    const fingerprint = key ? await sha256Hex(JSON.stringify([path, args])) : null;
    this.deps.assertActive();
    if (scope(ctx) !== scope(this.deps.context()) || ctx.configVersion !== this.deps.context().configVersion)
      throw new LiveError("conflict", "Project access changed.");
    const ts = now();
    this.prune(ts);
    if (key) {
      const prior = sql.exec<Row>("SELECT * FROM _live_compute_jobs WHERE owner=? AND idem=?", owner, key)[0];
      if (prior) {
        if (prior.fingerprint !== fingerprint)
          throw new LiveError("conflict", "Job key already used with different inputs.");
        return view(prior);
      }
    }
    const target = this.deps.resolve(path, server);
    const usage = this.usage();
    if (usage.reservedCpuMs + target.cpuMs > usage.dailyCpuMs)
      throw new LiveError("limit_exceeded", "Daily compute budget exhausted.");
    const count = sql.exec<{ n: number }>("SELECT COUNT(*) AS n FROM _live_compute_jobs WHERE due IS NOT NULL")[0]!.n;
    if (count >= MAX_PENDING) throw new LiveError("limit_exceeded", "Compute queue full.");
    this.deps.checkStorage(size + 1024);
    const jobId = crypto.randomUUID();
    sql.exec(
      `INSERT INTO _live_compute_jobs(id,owner,release,path,args,idem,fingerprint,status,progress,attempts,created,updated,due)
      VALUES(?,?,?,?,?,?,?,'queued',0,0,?,?,?)`,
      jobId,
      owner,
      target.release,
      path,
      args,
      key ?? null,
      fingerprint,
      ts,
      ts,
      ts,
    );
    const job = view(this.get(jobId, owner));
    await this.deps.syncAlarm();
    return job;
  }

  private payloadLimit() {
    return Math.min(this.deps.context().limits.maxPayloadBytes, 512 * 1024);
  }

  private prune(now: number) {
    this.deps.sql.exec(
      `DELETE FROM _live_compute_jobs WHERE due IS NULL AND
      (updated <= ? OR id NOT IN (SELECT id FROM _live_compute_jobs WHERE due IS NULL ORDER BY updated DESC,rowid DESC LIMIT ?))`,
      now - DAY,
      RETAIN,
    );
  }

  private async execute(target: Target, args: unknown, userId: string | null, job?: Row) {
    this.usage(target.cpuMs);
    let open = true;
    let updates = 0;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const progress = async (percent: number) => {
      if (!open || ++updates > 100 || !Number.isInteger(percent) || percent < 0 || percent > 100)
        throw new LiveError("invalid", "Invalid compute progress.");
      if (!job) return;
      const next = Math.min(percent, 99);
      if (next <= job.progress) return;
      // No copy of the (potentially large) argument log on a progress tick.
      const updated = this.deps.sql.exec(
        "UPDATE _live_compute_jobs SET progress=?,updated=? WHERE id=? AND status='running' AND attempts=? RETURNING id",
        next, this.deps.now(), job.id, job.attempts,
      );
      if (!updated.length) throw new LiveError("conflict", "Compute job stopped.");
      job.progress = next;
    };
    try {
      const raw = await Promise.race([
        target.run(args, userId, progress),
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new LiveError("unavailable", "Compute deadline exceeded.")),
            target.cpuMs + 5000,
          );
        }),
      ]);
      this.deps.assertActive();
      checkBytes(raw, this.payloadLimit() + 10);
      const parsed = JSON.parse(raw);
      if (!parsed || !Object.hasOwn(parsed, "value")) throw new LiveError("invalid", "Compute handler failed.");
      checkBytes(JSON.stringify(parsed.value), this.payloadLimit());
      return parsed.value;
    } catch (err) {
      if (err instanceof LiveError) throw err;
      throw new LiveError("unavailable", "Compute execution interrupted.");
    } finally {
      open = false;
      clearTimeout(timer);
    }
  }

  private async process(job: Row) {
    const { sql, now } = this.deps;
    let output: string | null = null;
    let error: string | null = null;
    let retryAt: number | null = null;
    if (job.attempts >= ATTEMPTS) {
      sql.exec(
        `UPDATE _live_compute_jobs SET status='failed',due=NULL,args='',updated=?,error='Compute interrupted.' WHERE id=?`,
        now(),
        job.id,
      );
      return;
    }
    const attempt = ++job.attempts;
    // A lease outlives the maximum wall deadline. Recovered attempts fence
    // progress and completion by attempt number as well as status.
    sql.exec(
      "UPDATE _live_compute_jobs SET attempts=?,status='running',updated=?,due=? WHERE id=?",
      attempt,
      now(),
      now() + 45_000,
      job.id,
    );
    try {
      const [origin, userId] = JSON.parse(job.owner) as [string, string | null];
      this.deps.assertActive();
      if (origin !== scope(this.deps.context())) throw new LiveError("conflict", "Job expired or interrupted.");
      const target = this.deps.resolve(job.path, userId === null);
      if (target.release !== job.release) throw new LiveError("conflict", "Compute deployment changed.");
      const value = await this.execute(target, JSON.parse(job.args), userId, job);
      if (this.deps.resolve(job.path, userId === null).release !== job.release)
        throw new LiveError("conflict", "Compute deployment changed.");
      const serialized = JSON.stringify(value);
      this.deps.checkStorage(bytes(serialized, this.payloadLimit()));
      output = serialized;
    } catch (err) {
      error = err instanceof LiveError ? err.message : "Compute execution failed.";
      if (attempt < ATTEMPTS && err instanceof LiveError && err.code === "unavailable") retryAt = now() + 1000;
    }
    sql.exec(
      `UPDATE _live_compute_jobs SET status=?,updated=?,due=?,output=?,error=?,
        args=CASE WHEN ? IS NULL THEN '' ELSE args END,progress=CASE WHEN ? IS NULL THEN 100 ELSE progress END
        WHERE id=? AND status='running' AND attempts=?`,
      retryAt ? "queued" : error ? "failed" : "completed",
      now(),
      retryAt,
      output,
      error,
      retryAt,
      error,
      job.id,
      attempt,
    );
  }

  async drain() {
    if (this.draining) return;
    this.draining = true;
    try {
      const { sql, now } = this.deps;
      const due = sql.exec<Row>("SELECT * FROM _live_compute_jobs WHERE due<=? ORDER BY due,rowid LIMIT 2", now());
      await Promise.all(due.map((job) => this.process(job)));
      this.prune(now());
    } finally {
      this.draining = false;
    }
  }
}
