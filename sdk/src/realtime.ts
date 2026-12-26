export const DEFAULT_REALTIME_TIMEOUT_MS = 10_000;
export const MAX_REALTIME_BATCH_ITEMS = 100;
export const MAX_REALTIME_INVALIDATE_TOPICS = 100;

export type RealtimeFetchLike = (
  input: string | URL | Request,
  init?: RequestInit,
) => Promise<Response>;

export interface RealtimeServerConfig {
  url: string;
  projectSlug: string;
  serverKey: string;
}

export interface RealtimeRequestOptions {
  hub?: string;
  shardKey?: string;
  timeoutMs?: number;
  fetch?: RealtimeFetchLike;
  config?: RealtimeServerConfig;
}

export interface PublishRealtimeEventOptions extends RealtimeRequestOptions {
  ephemeral?: boolean;
}

export interface PublishRealtimeBatchItem {
  topic: string;
  event: string;
  payload?: unknown;
  ephemeral?: boolean;
  hub?: string;
  shardKey?: string;
}

export interface PublishRealtimeBatchOptions extends RealtimeRequestOptions {
  ephemeral?: boolean;
}

export type InvalidateRealtimeTopicsOptions = RealtimeRequestOptions;

export type RealtimeSkippedResult = {
  ok: false;
  skipped: true;
  reason: "unconfigured";
};

export type RealtimeErrorResult = {
  ok: false;
  skipped: false;
  status: number;
  code?: string;
  error: string;
};

export type PublishRealtimeEventResult =
  | {
      ok: true;
      skipped: false;
      seq: number;
      delivered: number;
    }
  | RealtimeSkippedResult
  | RealtimeErrorResult;

export type PublishRealtimeBatchResult =
  | {
      ok: true;
      skipped: false;
      results: Array<{ seq: number; delivered: number }>;
      delivered: number;
      batches: number;
    }
  | (RealtimeSkippedResult & {
      results: Array<{ seq: number; delivered: number }>;
      delivered: 0;
      batches: 0;
    })
  | (RealtimeErrorResult & {
      results: Array<{ seq: number; delivered: number }>;
      delivered: number;
      batches: number;
    });

export type InvalidateRealtimeTopicsResult =
  | {
      ok: true;
      skipped: false;
      seqs: Record<string, number>;
      delivered: number;
      batches: number;
    }
  | (RealtimeSkippedResult & {
      seqs: Record<string, number>;
      delivered: 0;
      batches: 0;
    })
  | (RealtimeErrorResult & {
      seqs: Record<string, number>;
      delivered: number;
      batches: number;
    });

function buildProjectEndpoint(config: RealtimeServerConfig, subpath: string): string {
  const parsed = new URL(config.url);
  if (parsed.protocol !== "https:" && !(parsed.protocol === "http:" &&
      ["localhost", "127.0.0.1", "[::1]"].includes(parsed.hostname))) {
    throw new Error("Realtime server credentials require HTTPS or loopback.");
  }
  const basePath = parsed.pathname.replace(/\/+$/, "");
  const cleanSubpath = subpath.startsWith("/") ? subpath : `/${subpath}`;
  if (!config.projectSlug || basePath.includes("/v1/projects/")) {
    parsed.pathname = `${basePath}${cleanSubpath}`;
  } else {
    parsed.pathname = `${basePath}/v1/projects/${encodeURIComponent(config.projectSlug)}${cleanSubpath}`;
  }
  return parsed.toString();
}

function chunkArray<T>(items: readonly T[], size: number): T[][] {
  const chunks: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    chunks.push(items.slice(i, i + size));
  }
  return chunks;
}

async function postRealtimeJson<T>(
  config: RealtimeServerConfig,
  subpath: string,
  body: Record<string, unknown>,
  opts?: RealtimeRequestOptions,
): Promise<{ ok: true; data: T } | RealtimeErrorResult> {
  const fetchImpl = opts?.fetch ?? globalThis.fetch?.bind(globalThis);
  if (!fetchImpl) {
    return {
      ok: false,
      skipped: false,
      status: 0,
      code: "unavailable",
      error: "No fetch implementation available.",
    };
  }

  const endpoint = buildProjectEndpoint(config, subpath);
  const timeoutMs = opts?.timeoutMs ?? DEFAULT_REALTIME_TIMEOUT_MS;
  const controller = typeof AbortController !== "undefined" ? new AbortController() : null;
  const timer = controller ? setTimeout(() => controller.abort(), timeoutMs) : null;

  try {
    const response = await fetchImpl(endpoint, {
      method: "POST",
      redirect: "error",
      headers: {
        authorization: `Bearer ${config.serverKey}`,
        "content-type": "application/json",
      },
      body: JSON.stringify(body),
      ...(controller ? { signal: controller.signal } : {}),
    });

    const parsed = (await response.json().catch(() => null)) as Record<string, unknown> | null;
    if (!response.ok) {
      const code = typeof parsed?.code === "string" ? parsed.code : undefined;
      const errorMessage =
        typeof parsed?.error === "string"
          ? parsed.error
          : typeof parsed?.message === "string"
            ? parsed.message
            : `Andromedus realtime request failed with HTTP ${response.status}.`;
      return {
        ok: false,
        skipped: false,
        status: response.status,
        ...(code ? { code } : {}),
        error: errorMessage,
      };
    }

    return { ok: true, data: (parsed ?? {}) as T };
  } catch (err) {
    const isAbort = err instanceof Error && err.name === "AbortError";
    return {
      ok: false,
      skipped: false,
      status: isAbort ? 408 : 0,
      code: isAbort ? "timeout" : "network",
      error: err instanceof Error ? err.message : String(err),
    };
  } finally {
    if (timer) clearTimeout(timer);
  }
}

export async function publishRealtimeEvent(
  topic: string,
  event: string,
  payload: unknown = null,
  opts?: PublishRealtimeEventOptions,
): Promise<PublishRealtimeEventResult> {
  const normalizedTopic = topic.trim();
  const normalizedEvent = event.trim();
  if (!normalizedTopic || !normalizedEvent) {
    return {
      ok: false,
      skipped: false,
      status: 400,
      code: "invalid",
      error: "publishRealtimeEvent requires a non-empty topic and event.",
    };
  }

  const config = opts?.config;
  if (!config) {
    return { ok: false, skipped: true, reason: "unconfigured" };
  }

  const body: Record<string, unknown> = {
    topic: normalizedTopic,
    event: normalizedEvent,
    payload: payload ?? null,
  };
  if (opts?.ephemeral !== undefined) body.ephemeral = Boolean(opts.ephemeral);
  if (opts?.hub) body.hub = opts.hub;
  if (opts?.shardKey) body.shardKey = opts.shardKey;

  const res = await postRealtimeJson<{ seq?: number; delivered?: number }>(
    config,
    "/publish",
    body,
    opts,
  );
  if (!res.ok) return res;

  return {
    ok: true,
    skipped: false,
    seq: typeof res.data.seq === "number" ? res.data.seq : 0,
    delivered: typeof res.data.delivered === "number" ? res.data.delivered : 0,
  };
}

export async function publishRealtimeBatch(
  items: readonly PublishRealtimeBatchItem[],
  opts?: PublishRealtimeBatchOptions,
): Promise<PublishRealtimeBatchResult> {
  const config = opts?.config;
  if (!config) {
    return {
      ok: false,
      skipped: true,
      reason: "unconfigured",
      results: [],
      delivered: 0,
      batches: 0,
    };
  }

  if (items.length === 0) {
    return {
      ok: true,
      skipped: false,
      results: [],
      delivered: 0,
      batches: 0,
    };
  }

  const normalizedItems = items.map((item) => {
    const entry: Record<string, unknown> = {
      topic: item.topic.trim(),
      event: item.event.trim(),
      payload: item.payload ?? null,
    };
    if (item.ephemeral !== undefined) entry.ephemeral = Boolean(item.ephemeral);
    if (item.hub !== undefined) entry.hub = item.hub;
    if (item.shardKey !== undefined) entry.shardKey = item.shardKey;
    return entry;
  });

  const chunks = chunkArray(normalizedItems, MAX_REALTIME_BATCH_ITEMS);
  const aggregatedResults: Array<{ seq: number; delivered: number }> = [];
  let totalDelivered = 0;
  let completedBatches = 0;

  for (const chunk of chunks) {
    const body: Record<string, unknown> = { items: chunk };
    if (opts?.ephemeral !== undefined) body.ephemeral = Boolean(opts.ephemeral);
    if (opts?.hub) body.hub = opts.hub;
    if (opts?.shardKey) body.shardKey = opts.shardKey;

    const res = await postRealtimeJson<{
      results?: Array<{ seq: number; delivered: number }>;
      delivered?: number;
    }>(config, "/publish/batch", body, opts);

    if (!res.ok) {
      return {
        ...res,
        results: aggregatedResults,
        delivered: totalDelivered,
        batches: completedBatches,
      };
    }

    completedBatches += 1;
    if (Array.isArray(res.data.results)) {
      aggregatedResults.push(...res.data.results);
    }
    if (typeof res.data.delivered === "number") {
      totalDelivered += res.data.delivered;
    }
  }

  return {
    ok: true,
    skipped: false,
    results: aggregatedResults,
    delivered: totalDelivered,
    batches: completedBatches,
  };
}

export async function invalidateRealtimeTopics(
  topics: string | readonly string[],
  opts?: InvalidateRealtimeTopicsOptions,
): Promise<InvalidateRealtimeTopicsResult> {
  const config = opts?.config;
  if (!config) {
    return {
      ok: false,
      skipped: true,
      reason: "unconfigured",
      seqs: {},
      delivered: 0,
      batches: 0,
    };
  }

  const rawList = typeof topics === "string" ? [topics] : topics;
  const deduped: string[] = [];
  const seen = new Set<string>();
  for (const raw of rawList) {
    const cleaned = raw.trim();
    if (!cleaned || seen.has(cleaned)) continue;
    seen.add(cleaned);
    deduped.push(cleaned);
  }

  if (deduped.length === 0) {
    return {
      ok: true,
      skipped: false,
      seqs: {},
      delivered: 0,
      batches: 0,
    };
  }

  const chunks = chunkArray(deduped, MAX_REALTIME_INVALIDATE_TOPICS);
  const seqs: Record<string, number> = Object.create(null);
  let totalDelivered = 0;
  let completedBatches = 0;

  for (const chunk of chunks) {
    const body: Record<string, unknown> = { topics: chunk };
    if (opts?.hub) body.hub = opts.hub;
    if (opts?.shardKey) body.shardKey = opts.shardKey;

    const res = await postRealtimeJson<{
      seqs?: Record<string, number>;
      delivered?: number;
    }>(config, "/invalidate", body, opts);

    if (!res.ok) {
      return {
        ...res,
        seqs,
        delivered: totalDelivered,
        batches: completedBatches,
      };
    }

    completedBatches += 1;
    if (res.data.seqs && typeof res.data.seqs === "object") {
      Object.assign(seqs, res.data.seqs);
    }
    if (typeof res.data.delivered === "number") {
      totalDelivered += res.data.delivered;
    }
  }

  return {
    ok: true,
    skipped: false,
    seqs,
    delivered: totalDelivered,
    batches: completedBatches,
  };
}

/** Opaque binding identifiers are deterministic across servers and contain no raw IDs. */
export async function grantBinding(kind: string, id: string): Promise<string> {
  if (!kind || !id) throw new Error("A grant binding needs both a kind and id.");
  const bytes = new TextEncoder().encode(JSON.stringify([kind, id]));
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
  return Array.from(digest, n => n.toString(16).padStart(2, "0")).join("");
}

export type RealtimeGrant = { jti: string; expiry: number };

/** Register before releasing a signed JWT. Do not retry registration after releasing authorization locks. */
export function createRealtimeGrants(config: RealtimeServerConfig, options?: Pick<RealtimeRequestOptions, "fetch" | "timeoutMs">) {
  async function apply(bindings: readonly string[], grant?: RealtimeGrant) {
    const unique = [...new Set(bindings)];
    if (!unique.length || unique.some(key => !/^[a-f0-9]{64}$/.test(key)) ||
        (grant && (unique.length > 100 || !grant.jti || grant.jti.length > 256 ||
          !Number.isSafeInteger(grant.expiry) || grant.expiry <= Date.now()))) {
      throw new Error("Invalid realtime grant or binding.");
    }
    for (const chunk of chunkArray(unique, 100)) {
      const result = await postRealtimeJson<{ applied?: boolean }>(config, "/scope", {
        ...(grant ? { action: "register", jti: grant.jti, expiry: grant.expiry } : { action: "revoke" }),
        bindings: chunk,
      }, options);
      if (!result.ok || result.data.applied !== true) throw new Error("Realtime grant update was not acknowledged.");
    }
  }
  return {
    register: (grant: RealtimeGrant, bindings: readonly string[]) => apply(bindings, grant),
    revoke: (bindings: readonly string[]) => apply(bindings),
  };
}
