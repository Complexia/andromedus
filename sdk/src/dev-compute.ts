import { createHash, randomUUID } from "node:crypto";
import { Worker } from "node:worker_threads";
import type { BackendRuntime, ComputeTarget } from "./dev-functions.js";
import type { DevStorage } from "./dev-storage.js";
import type { ComputeUsage } from "./server.js";
import type { ComputeJob as Job } from "./compute-jobs.js";
import { ComputeQueue } from "./compute-queue.js";
import { AndromedusError } from "./types.js";

type Input = { path: string; args: unknown; userId: string | null };
export interface ComputeAttempt {
  target: ComputeTarget;
  server: boolean;
  input: Input;
  maxBytes: number;
}

interface RecordRow {
  job: Job;
  owner: string;
  key?: string;
  fingerprint?: string;
  revision: string;
  input?: Input;
}

const MAX_ATTEMPTS = 2;
const MAX_PARALLEL = 2;
const MAX_PENDING = 64;
const DAY = 86_400_000;

function execute(attempt: ComputeAttempt, signal: AbortSignal, progress: (percent: number) => void) {
  const source = import.meta.url.endsWith(".ts") ? "./dev-compute-worker.ts" : "./dev-compute-worker.js";
  return new Promise<unknown>((resolve, reject) => {
    const worker = new Worker(new URL(source, import.meta.url));
    // Bun can crash when terminating a worker during initialization. Wait for
    // its handshake before dispatching work or honoring an early cancellation.
    let ready = false;
    let done = false;
    const finish = (error?: Error, result?: unknown) => {
      if (done) return;
      done = true;
      clearTimeout(timeout);
      signal.removeEventListener("abort", cancel);
      // Bun may never resolve terminate() for non-yielding user code.
      // Keep deadlines and server shutdown bounded even in that case.
      const settle = () => error ? reject(error) : resolve(result);
      const fallback = setTimeout(() => {
        worker.unref();
        settle();
      }, 250);
      worker.terminate().then(settle, reject).finally(() => clearTimeout(fallback));
    };
    const cancel = () => finish(new AndromedusError("unavailable", "Compute interrupted."));
    const timeout = setTimeout(
      () => finish(new AndromedusError("timeout", "Compute deadline exceeded.")),
      attempt.target.cpuMs + 5000,
    );
    worker.on("message", (msg) => {
      if (done) return;
      if (!ready && msg?.ready === true) {
        ready = true;
        if (signal.aborted) return cancel();
        signal.addEventListener("abort", cancel, { once: true });
        try { worker.postMessage(attempt); } catch { cancel(); }
        return;
      }
      if (typeof msg?.progress === "number") progress(Math.min(msg.progress, 99));
      else if (typeof msg?.result === "string") {
        try {
          finish(undefined, JSON.parse(msg.result).value);
        } catch {
          finish(new AndromedusError("invalid", "Invalid compute result."));
        }
      } else finish(new AndromedusError(msg?.code || "invalid", msg?.error || "Compute failed."));
    });
    worker.once("error", cancel);
    worker.once("exit", cancel);
  });
}

// Only short state transitions use the storage connection. A handler never
// holds a database transaction, even if the operation waits for its result.
export function createDevCompute(backend: BackendRuntime, storage: DevStorage, project: string, maxBytes: number) {
  const running = new Set<Promise<unknown>>();
  function run(...args: Parameters<typeof execute>) {
    const task = execute(...args);
    running.add(task);
    const remove = () => running.delete(task);
    task.then(remove, remove);
    return task;
  }
  const jobs = new Map<string, RecordRow>();
  const active = new Map<string, AbortController>();
  let waiting: ComputeQueue | undefined;
  let closed = false;
  let budget: ComputeUsage = {
    day: "",
    dailyCpuMs: 300_000,
    maximumDailyCpuMs: 36_000_000,
    reservedCpuMs: 0,
    attempts: 0,
  };

  // Reserve the declared upper bound per attempt, including retries. This
  // simulates the admission policy locally and never creates a bill.
  function usage(reserve = 0, cap?: number) {
    const day = new Date().toISOString().slice(0, 10);
    if (day > budget.day) budget = { ...budget, day, reservedCpuMs: 0, attempts: 0 };
    if (cap !== undefined && (!Number.isSafeInteger(cap) || cap < 0 || cap > budget.maximumDailyCpuMs)) {
      throw new AndromedusError("invalid", "Invalid daily compute budget.");
    }
    const next = {
      ...budget,
      dailyCpuMs: cap ?? budget.dailyCpuMs,
      reservedCpuMs: budget.reservedCpuMs + reserve,
      attempts: budget.attempts + Number(reserve > 0),
    };
    if (reserve && next.reservedCpuMs > next.dailyCpuMs) {
      throw new AndromedusError("limit_exceeded", "Daily compute budget exhausted.");
    }
    if (cap !== undefined || reserve) {
      storage.computeWrite(project, "budget", JSON.stringify({ budget: next }));
      budget = next;
    }
    return next;
  }

  function save(row: RecordRow, patch: Partial<Job>) {
    const job = { ...row.job, ...patch, updatedAt: Date.now() };
    const persisted = { ...row, job };
    if (job.status !== "queued" && job.status !== "running") delete persisted.input;
    storage.computeWrite(project, job.id, JSON.stringify(persisted));
    jobs.set(job.id, persisted);
    return job;
  }

  function prune() {
    const cutoff = Date.now() - DAY;
    const terminal = [...jobs.values()].filter((row) => !row.input).sort((a, b) => b.job.updatedAt - a.job.updatedAt);
    for (const [index, { job }] of terminal.entries()) {
      if (index < 128 && job.updatedAt > cutoff) continue;
      storage.computeWrite(project, job.id, null);
      jobs.delete(job.id);
    }
  }

  function drain() {
    if (closed) return;
    for (const row of jobs.values()) {
      if (active.size >= MAX_PARALLEL) return;
      if (row.job.status !== "queued" || !row.input) continue;
      const target = backend.computeTarget(row.input.path, row.owner === "server");
      if (!target || target.revision !== row.revision) {
        save(row, { status: "failed", error: "Compute deployment changed." });
        continue;
      }
      try {
        usage(target.cpuMs);
      } catch (err) {
        if (!(err instanceof AndromedusError) || err.code !== "limit_exceeded") throw err;
        save(row, { status: "failed", error: err.message });
        continue;
      }
      const job = save(row, { status: "running", attempts: row.job.attempts + 1 });
      const control = new AbortController();
      active.set(job.id, control);
      void run(
        { target, input: row.input, server: row.owner === "server", maxBytes },
        control.signal,
        (percent) => {
          job.progress = Math.max(job.progress, percent);
          job.updatedAt = Date.now();
        },
      )
        .then(
          (result) => settle(job.id, { status: "completed", progress: 100, result }),
          (error) => {
            const retry =
              job.attempts < MAX_ATTEMPTS &&
              error instanceof AndromedusError &&
              (error.code === "timeout" || error.code === "unavailable");
            return settle(job.id, retry ? { status: "queued" } : { status: "failed", error: error.message });
          },
        )
        .catch((err) => console.error("Local compute state update failed", err));
    }
  }

  async function settle(id: string, patch: Partial<Job>) {
    if (closed) return;
    await storage.appRunRead(async () => {
      if (closed) return;
      active.delete(id);
      const row = jobs.get(id);
      if (row?.job.status === "running" && row.input) {
        save(
          row,
          backend.computeTarget(row.input.path, row.owner === "server")?.revision === row.revision
            ? patch
            : { status: "failed", error: "Compute deployment changed." },
        );
      }
      prune();
      // Keep the existing priority of durable jobs on the shared local pool.
      drain();
      if (active.size < MAX_PARALLEL) waiting?.grant();
    });
  }

  return {
    recover() {
      for (const json of storage.computeLoad(project)) {
        const row: RecordRow | { budget: ComputeUsage } = JSON.parse(json);
        if ("budget" in row) {
          budget = row.budget;
          continue;
        }
        if (row.job.status === "running") {
          save(
            row,
            row.job.attempts < MAX_ATTEMPTS
              ? { status: "queued" }
              : { status: "failed", error: "Compute interrupted." },
          );
        } else jobs.set(row.job.id, row);
      }
      prune();
      drain();
    },

    async call(body: Record<string, unknown>, userId: string | null, server: boolean, signal?: AbortSignal): Promise<unknown> {
      const owner = server ? "server" : userId ? "user:" + userId : "local";
      const { op, path, id, idempotencyKey: key } = body;
      const args = body.args ?? {};
      if (closed) throw new AndromedusError("unavailable", "Compute closed.");
      if (op === "usage" || op === "configure") {
        if (!server) throw new AndromedusError("forbidden", "Server key required.");
        return storage.appRunRead(async () => {
          if (closed) throw new AndromedusError("unavailable", "Compute closed.");
          if (op === "usage") return usage();
          if (typeof body.dailyCpuMs !== "number")
            throw new AndromedusError("invalid", "Missing daily compute budget.");
          return usage(0, body.dailyCpuMs);
        });
      }
      if (op === "run" || op === "start") {
        if (typeof path !== "string" || !path || path.length > 256)
          throw new AndromedusError("invalid", "Expected compute path.");
        const encoded = JSON.stringify(args);
        const size = Buffer.byteLength(encoded);
        if (size > maxBytes)
          throw new AndromedusError("payload_too_large", "Compute arguments exceed payload limit.");
        if (key !== undefined && (op !== "start" || typeof key !== "string" || !key.trim() || key.length > 128)) {
          throw new AndromedusError("invalid", "Supply a 1–128 character idempotency key only for start.");
        }
        const input = { path, args, userId };
        if (op === "run") {
          const target = backend.computeTarget(path, server);
          if (!target) throw new AndromedusError("not_found", "Compute function not found.");
          const queued = active.size >= MAX_PARALLEL;
          if (queued) waiting?.checkCapacity(size);
          const runId = randomUUID();
          const control = new AbortController();
          if (queued) {
            waiting ??= new ComputeQueue(
              () => new AndromedusError("limit_exceeded", "Compute workers busy."),
              () => new AndromedusError("unavailable", "Compute interrupted."),
            );
            await waiting.wait(size, signal, () => active.set(runId, control));
          } else active.set(runId, control);
          const cancel = () => control.abort();
          signal?.addEventListener("abort", cancel, { once: true });
          try {
            await storage.appRunRead(async () => {
              if (closed || signal?.aborted) throw new AndromedusError("unavailable", "Compute closed.");
              if (queued && backend.computeTarget(path, server)?.revision !== target.revision)
                throw new AndromedusError("conflict", "Compute deployment changed.");
              usage(target.cpuMs);
            });
            if (closed || signal?.aborted) throw new AndromedusError("unavailable", "Compute closed.");
            const value = await run({ target, input, server, maxBytes }, control.signal, () => {});
            if (backend.computeTarget(path, server)?.revision !== target.revision)
              throw new AndromedusError("conflict", "Compute deployment changed.");
            return value;
          } finally {
            signal?.removeEventListener("abort", cancel);
            await settle(runId, {});
          }
        }
        return storage.appRunRead(async () => {
          if (closed) throw new AndromedusError("unavailable", "Compute closed.");
          prune();
          const target = backend.computeTarget(path, server);
          if (!target) throw new AndromedusError("not_found", "Compute function not found.");
          const fingerprint = key
            ? createHash("sha256")
                .update(JSON.stringify([path, encoded]))
                .digest("hex")
            : undefined;
          if (key) {
            const existing = [...jobs.values()].find((row) => row.owner === owner && row.key === key);
            if (existing) {
              if (existing.fingerprint !== fingerprint)
                throw new AndromedusError("conflict", "Compute idempotency key already used.");
              return existing.job;
            }
          }
          const current = usage();
          if (current.reservedCpuMs + target.cpuMs > current.dailyCpuMs) {
            throw new AndromedusError("limit_exceeded", "Daily compute budget exhausted.");
          }
          if ([...jobs.values()].filter((row) => row.input).length >= MAX_PENDING) {
            throw new AndromedusError("limit_exceeded", "Too many pending compute jobs.");
          }
          const now = Date.now();
          const job: Job = {
            id: randomUUID(),
            status: "queued",
            createdAt: now,
            updatedAt: now,
            attempts: 0,
            progress: 0,
          };
          save({ job, owner, key, fingerprint, input, revision: target.revision }, {});
          drain();
          return jobs.get(job.id)!.job;
        });
      }
      if ((op !== "get" && op !== "cancel") || typeof id !== "string" || id.length !== 36)
        throw new AndromedusError("invalid", "Expected compute operation and job ID.");
      return storage.appRunRead(async () => {
        if (closed) throw new AndromedusError("unavailable", "Compute closed.");
        const row = jobs.get(id);
        if (!row || row.owner !== owner || (!row.input && row.job.updatedAt <= Date.now() - DAY)) {
          throw new AndromedusError("not_found", "Compute job not found.");
        }
        if (op === "get" || !row.input) return row.job;
        const job = save(row, { status: "canceled" });
        active.get(id)?.abort();
        prune();
        return job;
      });
    },

    async close() {
      closed = true;
      waiting?.close();
      for (const controller of active.values()) controller.abort();
      await Promise.allSettled(running);
      active.clear();
    },
  };
}
