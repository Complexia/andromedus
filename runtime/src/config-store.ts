import { isValidTier, resolveProjectLimits, SANDBOX_MAX_STORAGE_BYTES } from "./limits";
import {
  LiveError,
  managedProviders,
  type LiveApiKeyRole,
  type LiveEnv,
  type LiveHubRuntimeContext,
  type LiveProjectApiKey,
  type LiveProjectAuthConfig,
  type LiveProjectConfig,
  type LiveProjectShardConfig,
  type LiveTier,
} from "./types";

export const DEFAULT_CONFIG_CACHE_TTL_MS = 30_000;
export const DEFAULT_NEGATIVE_CACHE_TTL_MS = 30_000;
const MAX_POSITIVE_CONFIG_CACHE_ENTRIES = 5_000;
const MAX_NEGATIVE_CONFIG_CACHE_ENTRIES = 5_000;

interface PositiveCacheEntry {
  config: LiveProjectConfig;
  fetchedAt: number;
  ttlMs: number;
}

interface NegativeCacheEntry {
  fetchedAt: number;
  ttlMs: number;
}

const positiveConfigCache = new Map<string, PositiveCacheEntry>();
const negativeConfigCache = new Map<string, NegativeCacheEntry>();

function setBoundedCacheEntry<T extends { fetchedAt: number; ttlMs: number }>(
  cache: Map<string, T>,
  maxEntries: number,
  slug: string,
  entry: T,
  nowMs: number,
): void {
  if (cache.size >= maxEntries && !cache.has(slug)) {
    for (const [k, v] of cache) {
      if (nowMs - v.fetchedAt >= v.ttlMs) {
        cache.delete(k);
      }
    }
    if (cache.size >= maxEntries) {
      const oldestKey = cache.keys().next().value;
      if (oldestKey !== undefined) {
        cache.delete(oldestKey);
      }
    }
  }
  cache.set(slug, entry);
}

function setPositiveConfigCacheEntry(
  slug: string,
  config: LiveProjectConfig,
  fetchedAt: number,
  ttlMs: number,
): void {
  negativeConfigCache.delete(slug);
  setBoundedCacheEntry(
    positiveConfigCache,
    MAX_POSITIVE_CONFIG_CACHE_ENTRIES,
    slug,
    { config, fetchedAt, ttlMs },
    fetchedAt,
  );
}

function setNegativeConfigCacheEntry(slug: string, fetchedAt: number, ttlMs: number): void {
  positiveConfigCache.delete(slug);
  setBoundedCacheEntry(
    negativeConfigCache,
    MAX_NEGATIVE_CONFIG_CACHE_ENTRIES,
    slug,
    { fetchedAt, ttlMs },
    fetchedAt,
  );
}

export function getCachedProjectConfig(slug: string, nowMs = Date.now()): LiveProjectConfig | null {
  const normalizedSlug = slug.trim().toLowerCase();
  if (!normalizedSlug) return null;
  const cached = positiveConfigCache.get(normalizedSlug);
  if (cached && nowMs - cached.fetchedAt < cached.ttlMs) {
    return cached.config;
  }
  return null;
}

export function invalidateProjectConfig(slug?: string): void {
  if (slug && slug.trim().length > 0) {
    const key = slug.trim().toLowerCase();
    positiveConfigCache.delete(key);
    negativeConfigCache.delete(key);
  } else {
    positiveConfigCache.clear();
    negativeConfigCache.clear();
  }
}

const MAX_INLINE_JWKS_KEYS = 32;

function normalizeProjectConfig(
  raw: Record<string, unknown>,
  opts?: { allowUnmetered?: boolean },
): LiveProjectConfig {
  const id = typeof raw.id === "string" ? raw.id.trim() : "";
  const slug = typeof raw.slug === "string" ? raw.slug.trim().toLowerCase() : "";
  if (!id || !slug) {
    throw new LiveError("unavailable", "Invalid project configuration returned by control plane.", 503);
  }

  const tier: LiveTier = isValidTier(raw.tier) ? raw.tier : "free";
  const status = raw.status === "suspended" ? "suspended" : "active";
  const isAnonymous = typeof raw.isAnonymous === "boolean" ? raw.isAnonymous : false;
  const unmetered = opts?.allowUnmetered === true && raw.unmetered === true;
  const account = !unmetered && !isAnonymous && typeof raw.ownerId === "string" && raw.ownerId &&
    (raw.usageMode === "shadow" || raw.usageMode === "enforce" || raw.usageMode === "prepaid")
    ? { owner: raw.ownerId, tier, periodStart: Number(raw.usagePeriodStart) || undefined, periodEnd: Number(raw.usagePeriodEnd) || undefined, revision: Number(raw.usageRevision) || 0, mode: raw.usageMode } as const
    : undefined;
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
  const managed = rawAuth.managed as Record<string, unknown> | undefined;
  const rawJwks =
    rawAuth.jwks && typeof rawAuth.jwks === "object" && !Array.isArray(rawAuth.jwks)
      ? (rawAuth.jwks as { keys?: unknown })
      : null;
  const jwksKeys = Array.isArray(rawJwks?.keys)
    ? rawJwks.keys
        .filter((k): k is JsonWebKey => Boolean(k && typeof k === "object" && !Array.isArray(k)))
        .slice(0, MAX_INLINE_JWKS_KEYS)
    : [];
  const scopedTopicPrefixes = Array.isArray(rawAuth.scopedTopicPrefixes)
    ? rawAuth.scopedTopicPrefixes
        .filter((p): p is string => typeof p === "string" && p.trim().length > 0)
        .map((p) => p.trim())
    : [];
  const authConfig: LiveProjectAuthConfig = {
    ...(managed && { managed: {
      guest: managed.guest === true,
      email: !isAnonymous && managed.email === true,
      google: !isAnonymous && managed.google === true,
      ...(!isAnonymous && Object.fromEntries(managedProviders
        .filter(method => managed[method] === true).map(method => [method, true]))),
    } }),
    mode,
    jwksUrl: typeof rawAuth.jwksUrl === "string" ? rawAuth.jwksUrl : null,
    ...(jwksKeys.length > 0 ? { jwks: { keys: jwksKeys } } : {}),
    issuer: typeof rawAuth.issuer === "string" ? rawAuth.issuer : null,
    audience: typeof rawAuth.audience === "string" ? rawAuth.audience : null,
    allowAnonymous: typeof rawAuth.allowAnonymous === "boolean" ? rawAuth.allowAnonymous : mode === "open",
    ...(scopedTopicPrefixes.length > 0 ? { scopedTopicPrefixes } : {}),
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
    ...(account && { account }),
    slug,
    status,
    tier,
    limits,
    allowedOrigins,
    authConfig,
    ...(managed && typeof raw.managedSigningSecret === "string" && { managedSigningSecret: raw.managedSigningSecret }),
    signingSecret: typeof raw.signingSecret === "string" ? raw.signingSecret : "",
    shardConfig,
    apiKeys,
    webhookUrl: typeof raw.webhookUrl === "string" && raw.webhookUrl.trim() ? raw.webhookUrl.trim() : null,
    hostedLabel: typeof raw.hostedLabel === "string" && /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(raw.hostedLabel)
      ? raw.hostedLabel : null,
    configVersion: typeof raw.updatedAt === "string" ? Date.parse(raw.updatedAt) || undefined : undefined,
    isAnonymous: typeof raw.isAnonymous === "boolean" ? raw.isAnonymous : false,
    expiresAt: typeof raw.expiresAt === "string" && raw.expiresAt.trim() ? raw.expiresAt.trim() : null,
    ...(unmetered && { unmetered: true }),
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
          return normalizeProjectConfig(item as Record<string, unknown>, { allowUnmetered: true });
        }
      }
    }
    return null;
  }

  if (parsed && typeof parsed === "object") {
    const map = parsed as Record<string, unknown>;
    const direct = map[slug];
    if (direct && typeof direct === "object") {
      return normalizeProjectConfig({ slug, ...(direct as Record<string, unknown>) }, { allowUnmetered: true });
    }
  }
  return null;
}

export function buildRuntimeContext(project: LiveProjectConfig, hub: string): LiveHubRuntimeContext {
  return {
    projectId: project.id,
    ...(project.account && { account: project.account }),
    projectSlug: project.slug,
    tier: project.tier,
    hub,
    limits: project.limits,
    authConfig: project.authConfig,
    signingSecret: project.signingSecret,
    ...(project.managedSigningSecret && { managedSigningSecret: project.managedSigningSecret }),
    webhookUrl: project.webhookUrl ?? null,
    status: project.status,
    configVersion: project.configVersion,
    isAnonymous: project.isAnonymous ?? false,
    expiresAt: project.expiresAt ?? null,
    ...(project.unmetered && { unmetered: true }),
  };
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
    const cachedPos = positiveConfigCache.get(normalizedSlug);
    if (cachedPos && nowMs - cachedPos.fetchedAt < cachedPos.ttlMs) {
      return cachedPos.config;
    }
    const cachedNeg = negativeConfigCache.get(normalizedSlug);
    if (cachedNeg && nowMs - cachedNeg.fetchedAt < cachedNeg.ttlMs) {
      return null;
    }
  }

  const staticProject = lookupStaticProject(normalizedSlug, env.DURANGO_LIVE_STATIC_PROJECTS_JSON);
  if (staticProject) {
    setPositiveConfigCacheEntry(normalizedSlug, staticProject, nowMs, ttlMs);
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
      redirect: "manual",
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
    setNegativeConfigCacheEntry(normalizedSlug, nowMs, Math.min(ttlMs, DEFAULT_NEGATIVE_CACHE_TTL_MS));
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
  setPositiveConfigCacheEntry(normalizedSlug, config, nowMs, ttlMs);
  return config;
}
