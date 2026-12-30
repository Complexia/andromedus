import { AndromedusError } from "./types.js";

/** A serialized ID is still a string. Preserve the output type when passing a fresh ID to get or useJob. */
export type ComputeJobId<T = unknown> = string & { readonly __computeResult?: T };

export interface ComputeJob<T = unknown> {
  id: ComputeJobId<T>;
  status: "queued" | "running" | "completed" | "failed" | "canceled";
  progress: number;
  attempts: number;
  createdAt: number;
  updatedAt: number;
  result?: T;
  error?: string;
}

export function parseComputeJob<T>(value: unknown, id?: string): ComputeJob<T> {
  const job = value as ComputeJob<T> | null;
  if (
    !job ||
    typeof job.id !== "string" ||
    !job.id ||
    (id !== undefined && job.id !== id) ||
    !["queued", "running", "completed", "failed", "canceled"].includes(job.status) ||
    !Number.isFinite(job.progress) ||
    !Number.isInteger(job.attempts) ||
    !Number.isFinite(job.createdAt) ||
    !Number.isFinite(job.updatedAt)
  ) {
    throw new AndromedusError("invalid", "Invalid Compute job response.");
  }
  return job;
}

/** Only status reads repeat. Wait for each response and back off on idle or transient errors. */
export function watchComputeJob<T>(
  watches: Set<() => void>,
  get: (signal: AbortSignal) => Promise<ComputeJob<T>>,
  listener: (job: ComputeJob<T>) => void,
  onError: (error: AndromedusError) => void,
): () => void {
  let timer: ReturnType<typeof setTimeout> | undefined;
  let active: AbortController | undefined;
  let timeout: ReturnType<typeof setTimeout> | undefined;
  let delay = 250;
  let failures = 0;
  let previous: ComputeJob<T> | undefined;
  const stop = () => {
    if (!watches.delete(stop)) return;
    clearTimeout(timer);
    clearTimeout(timeout);
    active?.abort();
  };
  const poll = async () => {
    active = new AbortController();
    timeout = setTimeout(() => active?.abort(), 15_000);
    let job: ComputeJob<T>;
    try {
      job = await get(active.signal);
    } catch (cause) {
      if (!watches.has(stop)) return;
      const error =
        cause instanceof AndromedusError
          ? cause
          : new AndromedusError("network", "Failed to read Compute job.", { cause });
      if (++failures <= 4 && ["timeout", "network", "unavailable", "internal"].includes(error.code)) {
        timer = setTimeout(poll, 500 * 2 ** (failures - 1));
      } else {
        stop();
        onError(error);
      }
      return;
    } finally {
      clearTimeout(timeout);
      active = undefined;
    }
    if (!watches.has(stop)) return;
    failures = 0;
    const changed =
      !previous ||
      previous.status !== job.status ||
      previous.updatedAt !== job.updatedAt ||
      previous.progress !== job.progress ||
      previous.attempts !== job.attempts;
    if (job.status === "queued" || job.status === "running") {
      delay = changed ? 250 : Math.min(delay * 2, 4000);
      timer = setTimeout(poll, delay);
    } else {
      stop();
    }
    previous = job;
    if (changed) {
      try {
        listener(job);
      } catch (cause) {
        stop();
        onError(new AndromedusError("internal", "Compute job listener failed.", { cause }));
      }
    }
  };
  watches.add(stop);
  void poll();
  return stop;
}
