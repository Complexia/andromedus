import { isValidTier, resolveProjectLimits, SANDBOX_MAX_STORAGE_BYTES } from "./limits";
import {
  LiveError,
  type LiveApiKeyRole,
  type LiveEnv,
  type LiveProjectApiKey,
  type LiveProjectAuthConfig,
  type LiveProjectConfig,
  type LiveProjectShardConfig,
  type LiveTier,
} from "./types";

export const DEFAULT_CONFIG_CACHE_TTL_MS = 30_000;
export const DEFAULT_NEGATIVE_CACHE_TTL_MS = 30_000;
const MAX_CONFIG_CACHE_ENTRIES = 5_000;

interface CacheEntry {
  config: LiveProjectConfig | null;
  fetchedAt: number;
  ttlMs: number;
}

const projectConfigCache = new Map<string, CacheEntry>();

function setConfigCacheEntry(slug: string, entry: CacheEntry, nowMs: number): void {
  if (projectConfigCache.size >= MAX_CONFIG_CACHE_ENTRIES && !projectConfigCache.has(slug)) {
    for (const [k, v] of projectConfigCache) {
      if (nowMs - v.fetchedAt >= v.ttlMs) {
        projectConfigCache.delete(k);
      }
    }
    if (projectConfigCache.size >= MAX_CONFIG_CACHE_ENTRIES) {
      const oldestKey = projectConfigCache.keys().next().value;
      if (oldestKey !== undefined) {
        projectConfigCache.delete(oldestKey);
      }
    }
  }
  projectConfigCache.set(slug, entry);
}

export function getCachedProjectConfig(slug: string, nowMs = Date.now()): LiveProjectConfig | null {
  const normalizedSlug = slug.trim().toLowerCase();
  if (!normalizedSlug) return null;
  const cached = projectConfigCache.get(normalizedSlug);
  if (cached && cached.config !== null && nowMs - cached.fetchedAt < cached.ttlMs) {
    return cached.config;
  }
  return null;
}

export function invalidateProjectConfig(slug?: string): void {
  if (slug && slug.trim().length > 0) {
    projectConfigCache.delete(slug.trim().toLowerCase());
  } else {
    projectConfigCache.clear();
  }
}

function normalizeProjectConfig(raw: Record<string, unknown>): LiveProjectConfig {
  const id = typeof raw.id === "string" ? raw.id.trim() : "";
  const slug = typeof raw.slug === "string" ? raw.slug.trim().toLowerCase() : "";
  if (!id || !slug) {
    throw new LiveError("unavailable", "Invalid project configuration returned by control plane.", 503);
  }

  const tier: LiveTier = isValidTier(raw.tier) ? raw.tier : "free";
  const status = raw.status === "suspended" ? "suspended" : "active";
  const isAnonymous = typeof raw.isAnonymous === "boolean" ? raw.isAnonymous : false;
  const rawLimits =
    raw.limits && typeof raw.limits === "object" ? (raw.limits as Record<string, unknown>) : undefined;
  const limits = resolveProjectLimits(
    tier,
    rawLimits
      ? {
          maxConnectionsPerProject:
            (rawLimits.maxConnectionsPerProject as number | undefined) ??
            (rawLimits.maxConnections as number | undefined),
          monthlyEvents: rawLimits.monthlyEvents as number | undefined,
          maxPayloadBytes: rawLimits.maxPayloadBytes as number | undefined,
          maxTopicsPerSocket: rawLimits.maxTopicsPerSocket as number | undefined,
          maxRingEventsPerTopic:
            (rawLimits.maxRingEventsPerTopic as number | undefined) ??
            (rawLimits.replayRingSize as number | undefined),
          maxPendingJobs:
            (rawLimits.maxPendingJobs as number | undefined) ??
            (rawLimits.maxPendingJobsPerHub as number | undefined),
          maxShards: isAnonymous ? 1 : (rawLimits.maxShards as number | undefined),
          maxStorageBytes:
            (rawLimits.maxStorageBytes as number | undefined) ??
            (isAnonymous ? SANDBOX_MAX_STORAGE_BYTES : undefined),
        }
      : isAnonymous
        ? { maxShards: 1, maxStorageBytes: SANDBOX_MAX_STORAGE_BYTES }
        : undefined,
  );

  const allowedOrigins = Array.isArray(raw.allowedOrigins)
    ? raw.allowedOrigins.filter((o): o is string => typeof o === "string" && o.trim().length > 0)
    : [];

  const rawAuth =
    raw.authConfig && typeof raw.authConfig === "object" ? (raw.authConfig as Record<string, unknown>) : {};
  const mode =
    rawAuth.mode === "jwks" || rawAuth.mode === "hs256" || rawAuth.mode === "mixed" || rawAuth.mode === "open"
      ? rawAuth.mode
      : "open";
  const authConfig: LiveProjectAuthConfig = {
    mode,
    jwksUrl: typeof rawAuth.jwksUrl === "string" ? rawAuth.jwksUrl : null,
    issuer: typeof rawAuth.issuer === "string" ? rawAuth.issuer : null,
    audience: typeof rawAuth.audience === "string" ? rawAuth.audience : null,
    allowAnonymous: typeof rawAuth.allowAnonymous === "boolean" ? rawAuth.allowAnonymous : mode === "open",
  };

  const rawShard =
    raw.shardConfig && typeof raw.shardConfig === "object" ? (raw.shardConfig as Record<string, unknown>) : {};
  const shardConfig: LiveProjectShardConfig = {
    strategy: rawShard.strategy === "auto" ? "auto" : "manual",
    shardCount:
      typeof rawShard.shardCount === "number" && Number.isFinite(rawShard.shardCount) && rawShard.shardCount >= 1
        ? Math.min(limits.maxShards, Math.floor(rawShard.shardCount))
        : 1,
  };

  const apiKeys: LiveProjectApiKey[] = Array.isArray(raw.apiKeys)
    ? raw.apiKeys
        .filter((k): k is Record<string, unknown> => Boolean(k && typeof k === "object"))
        .map((k): LiveProjectApiKey => {
          const role: LiveApiKeyRole =
            k.role === "publishable" || k.role === "server" || k.role === "admin" ? k.role : "server";
          return {
            id: typeof k.id === "string" ? k.id : "",
            role,
            keyHash: typeof k.keyHash === "string" ? k.keyHash : "",
          };
        })
        .filter((k) => k.id.length > 0 && k.keyHash.length > 0)
    : [];

  return {
    id,
    slug,
    status,
    tier,
    limits,
    allowedOrigins,
    authConfig,
    signingSecret: typeof raw.signingSecret === "string" ? raw.signingSecret : "",
    shardConfig,
    apiKeys,
    webhookUrl: typeof raw.webhookUrl === "string" && raw.webhookUrl.trim() ? raw.webhookUrl.trim() : null,
    isAnonymous: typeof raw.isAnonymous === "boolean" ? raw.isAnonymous : false,
    expiresAt: typeof raw.expiresAt === "string" && raw.expiresAt.trim() ? raw.expiresAt.trim() : null,
  };
}

function lookupStaticProject(slug: string, rawJson: string | undefined): LiveProjectConfig | null {
  if (!rawJson || !rawJson.trim()) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawJson);
  } catch {
    throw new LiveError("unavailable", "DURANGO_LIVE_STATIC_PROJECTS_JSON is not valid JSON.", 503);
  }

  if (Array.isArray(parsed)) {
    for (const item of parsed) {
      if (item && typeof item === "object" && typeof (item as { slug?: unknown }).slug === "string") {
        if ((item as { slug: string }).slug.trim().toLowerCase() === slug) {
          return normalizeProjectConfig(item as Record<string, unknown>);
        }
      }
    }
    return null;
  }

  if (parsed && typeof parsed === "object") {
    const map = parsed as Record<string, unknown>;
    const direct = map[slug];
    if (direct && typeof direct === "object") {
      return normalizeProjectConfig({ slug, ...(direct as Record<string, unknown>) });
    }
  }
  return null;
}

export async function getProjectConfig(
  slug: string,
  env: Pick<
    LiveEnv,
    | "DURANGO_CONTROL_PLANE_URL"
    | "DURANGO_LIVE_CONTROL_SECRET"
    | "DURANGO_CONTROL_PLANE_SECRET"
    | "DURANGO_LIVE_STATIC_PROJECTS_JSON"
  >,
  opts?: { fetchImpl?: typeof fetch; now?: () => number; ttlMs?: number; bypassCache?: boolean },
): Promise<LiveProjectConfig | null> {
  const normalizedSlug = slug.trim().toLowerCase();
  if (!normalizedSlug) return null;

  const now = opts?.now ?? (() => Date.now());
  const ttlMs = opts?.ttlMs ?? DEFAULT_CONFIG_CACHE_TTL_MS;
  const nowMs = now();

  if (!opts?.bypassCache) {
    const cached = projectConfigCache.get(normalizedSlug);
    if (cached && nowMs - cached.fetchedAt < cached.ttlMs) {
      return cached.config;
    }
  }

  const staticProject = lookupStaticProject(normalizedSlug, env.DURANGO_LIVE_STATIC_PROJECTS_JSON);
  if (staticProject) {
    setConfigCacheEntry(normalizedSlug, { config: staticProject, fetchedAt: nowMs, ttlMs }, nowMs);
    return staticProject;
  }

  const baseUrl = env.DURANGO_CONTROL_PLANE_URL?.trim().replace(/\/+$/, "");
  if (!baseUrl) {
    return null;
  }

  const fetchImpl = opts?.fetchImpl ?? fetch;
  const targetUrl = `${baseUrl}/api/live/internal/projects/${encodeURIComponent(normalizedSlug)}`;
  const headers = new Headers({ accept: "application/json" });
  const controlSecret =
    env.DURANGO_LIVE_CONTROL_SECRET?.trim() || env.DURANGO_CONTROL_PLANE_SECRET?.trim();
  if (controlSecret) {
    headers.set("authorization", `Bearer ${controlSecret}`);
  }

  let res: Response;
  try {
    res = await fetchImpl(targetUrl, {
      method: "GET",
      headers,
      redirect: "error",
      signal: AbortSignal.timeout(5_000),
    });
  } catch (err) {
    throw new LiveError(
      "unavailable",
      `Control plane lookup failed: ${err instanceof Error ? err.message : String(err)}`,
      503,
    );
  }

  if (res.status === 404) {
    setConfigCacheEntry(
      normalizedSlug,
      { config: null, fetchedAt: nowMs, ttlMs: Math.min(ttlMs, DEFAULT_NEGATIVE_CACHE_TTL_MS) },
      nowMs,
    );
    return null;
  }
  if (!res.ok) {
    throw new LiveError("unavailable", `Control plane returned HTTP ${res.status}.`, 503);
  }

  let data: unknown;
  try {
    data = await res.json();
  } catch {
    throw new LiveError("unavailable", "Control plane returned invalid JSON.", 503);
  }

  const rawProject =
    data && typeof data === "object" && "project" in data && (data as { project?: unknown }).project
      ? (data as { project: Record<string, unknown> }).project
      : (data as Record<string, unknown>);

  const config = normalizeProjectConfig(rawProject);
  setConfigCacheEntry(normalizedSlug, { config, fetchedAt: nowMs, ttlMs }, nowMs);
  return config;
}
