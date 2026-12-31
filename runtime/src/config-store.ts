import { isValidTier, resolveProjectLimits, SANDBOX_MAX_STORAGE_BYTES } from "./limits";
import {
  LIVE_LOCATION_HINTS,
  LiveError,
  managedProviders,
  type LiveApiKeyRole,
  type LiveEnv,
  type LiveHubRuntimeContext,
  type LiveLocationHint,
  type LiveProjectApiKey,
  type LiveProjectAuthConfig,
  type LiveProjectConfig,
  type LiveProjectShardConfig,
  type LiveTier,
} from "./types";

export const DEFAULT_CONFIG_CACHE_TTL_MS = 300_000;
export const PREVIEW_CONFIG_CACHE_TTL_MS = 30_000;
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
// For calls gated by the hub only. Never feed a route into the general
// project cache. Keep the router TTL short so a new owner's credentials
// can replace those of a claimed project even on an otherwise idle isolate.
const previewRouting = new Map<string, PositiveCacheEntry>();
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
  previewRouting.delete(slug);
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
  previewRouting.delete(slug);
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

// Never let a regional hint shadow static configuration or a known deletion.
export function mayRestorePreview(slug: string, env: LiveEnv, now: number) {
  const missing = negativeConfigCache.get(slug);
  return !!env.DURANGO_CONTROL_PLANE_URL && !(missing && now - missing.fetchedAt < missing.ttlMs) &&
    !lookupStaticProject(slug, env.DURANGO_LIVE_STATIC_PROJECTS_JSON);
}

export function rememberPreviewRoute(project: LiveProjectConfig, now: number) {
  setBoundedCacheEntry(previewRouting, MAX_POSITIVE_CONFIG_CACHE_ENTRIES, project.slug,
    { config: project, fetchedAt: now, ttlMs: PREVIEW_CONFIG_CACHE_TTL_MS }, now);
}

export function cachedPreviewRoute(slug: string, now: number) {
  const entry = previewRouting.get(slug);
  return entry && now - entry.fetchedAt < entry.ttlMs ? entry.config : null;
}

export function invalidateProjectConfig(slug?: string): void {
  if (slug && slug.trim().length > 0) {
    const key = slug.trim().toLowerCase();
    previewRouting.delete(key);
    positiveConfigCache.delete(key);
    negativeConfigCache.delete(key);
  } else {
    previewRouting.clear();
    positiveConfigCache.clear();
    negativeConfigCache.clear();
    probe = undefined;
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
  const rawAccount =
    opts?.allowUnmetered === true && raw.account && typeof raw.account === "object"
      ? (raw.account as Record<string, unknown>)
      : undefined;
  const accountOwner =
    typeof raw.ownerId === "string" && raw.ownerId
      ? raw.ownerId
      : typeof rawAccount?.owner === "string" && rawAccount.owner
        ? rawAccount.owner
        : undefined;
  const accountMode =
    raw.usageMode === "shadow" || raw.usageMode === "enforce" || raw.usageMode === "prepaid"
      ? raw.usageMode
      : rawAccount?.mode === "shadow" || rawAccount?.mode === "enforce" || rawAccount?.mode === "prepaid"
        ? rawAccount.mode
        : undefined;
  const account = !unmetered && !isAnonymous && accountOwner && accountMode
    ? {
        owner: accountOwner,
        tier: isValidTier(rawAccount?.tier) ? rawAccount.tier : tier,
        periodStart: Number(raw.usagePeriodStart ?? rawAccount?.periodStart) || undefined,
        periodEnd: Number(raw.usagePeriodEnd ?? rawAccount?.periodEnd) || undefined,
        revision: Number(raw.usageRevision ?? rawAccount?.revision) || 0,
        mode: accountMode,
      } as const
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
  const rawHint = typeof rawShard.locationHint === "string"
    ? rawShard.locationHint.trim()
    : typeof raw.locationHint === "string"
      ? raw.locationHint.trim()
      : "";
  const locationHint = (LIVE_LOCATION_HINTS as readonly string[]).includes(rawHint)
    ? (rawHint as LiveLocationHint)
    : undefined;
  const shardConfig: LiveProjectShardConfig = {
    strategy: rawShard.strategy === "auto" ? "auto" : "manual",
    shardCount:
      typeof rawShard.shardCount === "number" && Number.isFinite(rawShard.shardCount) && rawShard.shardCount >= 1
        ? Math.min(limits.maxShards, Math.floor(rawShard.shardCount))
        : 1,
    ...(locationHint ? { locationHint } : {}),
  };

  const apiKeys: LiveProjectApiKey[] = Array.isArray(raw.apiKeys)
    ? raw.apiKeys
        .filter((k): k is Record<string, unknown> => Boolean(k && typeof k === "object"))
        .filter(k => k.role === "publishable" || k.role === "server" || k.role === "admin")
        .map((k): LiveProjectApiKey => {
          const role = k.role as LiveApiKeyRole;
          return {
            id: typeof k.id === "string" ? k.id : "",
            role,
            keyHash: typeof k.keyHash === "string" ? k.keyHash : "",
          };
        })
        .filter((k) => k.id.length > 0 && k.keyHash.length > 0)
    : [];

  // Separate field so older runtimes never interpret a deployment grant
  // as a server key. No grant without an explicit, parseable expiry.
  const deployKeys = Array.isArray(raw.deployKeys) ? raw.deployKeys.flatMap(k =>
    k && typeof k.id === "string" && k.id && typeof k.keyHash === "string" && /^[a-f0-9]{64}$/.test(k.keyHash) &&
      typeof k.expiresAt === "string" && Number.isFinite(Date.parse(k.expiresAt))
      ? [{ id: k.id, keyHash: k.keyHash, role: "deploy" as const, expiresAt: k.expiresAt }] : []) : [];
  return {
    id,
    ...(deployKeys.length && { deployKeys }),
    ...(raw.protectedApp === true && { protectedApp: true }),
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
    ...(isAnonymous && !opts?.allowUnmetered && raw.localPreview === true && { localPreview: true }),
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
    ...(project.shardConfig?.locationHint && { locationHint: project.shardConfig.locationHint }),
    tier: project.tier,
    hub,
    limits: project.limits,
    // Expired scoped sockets must lose access even on an otherwise open project.
    authConfig: /^scoped-\d+$/.test(hub)
      ? { ...project.authConfig, mode: project.authConfig.mode === "open" ? "mixed" : project.authConfig.mode, allowAnonymous: false }
      : project.authConfig,
    signingSecret: project.signingSecret,
    ...(project.managedSigningSecret && { managedSigningSecret: project.managedSigningSecret }),
    webhookUrl: project.webhookUrl ?? null,
    status: project.status,
    configVersion: project.configVersion,
    ...(project.protectedApp && { protectedApp: true }),
    isAnonymous: project.isAnonymous ?? false,
    expiresAt: project.expiresAt ?? null,
    ...(project.unmetered && { unmetered: true }),
  };
}

type ControlPlaneEnv = Pick<
  LiveEnv,
  "DURANGO_CONTROL_PLANE_URL" | "DURANGO_LIVE_CONTROL_SECRET" | "DURANGO_CONTROL_PLANE_SECRET"
>;

/** Requests one project from the control plane. Returns null when no control plane is configured. */
async function requestProject(slug: string, env: ControlPlaneEnv, fetchImpl: typeof fetch): Promise<Response | null> {
  const baseUrl = env.DURANGO_CONTROL_PLANE_URL?.trim().replace(/\/+$/, "");
  if (!baseUrl) return null;

  const headers = new Headers({ accept: "application/json" });
  const controlSecret =
    env.DURANGO_LIVE_CONTROL_SECRET?.trim() || env.DURANGO_CONTROL_PLANE_SECRET?.trim();
  if (controlSecret) {
    headers.set("authorization", `Bearer ${controlSecret}`);
  }

  try {
    return await fetchImpl(`${baseUrl}/api/live/internal/projects/${encodeURIComponent(slug)}`, {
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
}

// Reserved by the control plane, so no customer project can ever use it.
const PROBE_SLUG = "api";
const PROBE_TTL_MS = 10_000;
let probe: { checkedAt: number; problem: string | null } | undefined;

/**
 * Looks up a project that cannot exist, skipping the config cache. Resolves to
 * null when the control plane gives its own "not found" answer, or to the
 * problem. Each isolate reuses an answer for 10 seconds, so a public endpoint
 * can call this without passing every hit on.
 */
export async function probeControlPlane(
  env: ControlPlaneEnv,
  opts?: { fetchImpl?: typeof fetch; now?: () => number },
): Promise<string | null> {
  const nowMs = (opts?.now ?? Date.now)();
  if (probe && nowMs - probe.checkedAt < PROBE_TTL_MS) return probe.problem;
  // Others get the last answer while this request refreshes it. Never share the
  // pending lookup: Workers cancels it if the request that started it goes away.
  if (probe) probe.checkedAt = nowMs;
  const problem = await runProbe(env, opts?.fetchImpl ?? fetch);
  probe = { checkedAt: nowMs, problem };
  return problem;
}

async function runProbe(env: ControlPlaneEnv, fetchImpl: typeof fetch): Promise<string | null> {
  try {
    const res = await requestProject(PROBE_SLUG, env, fetchImpl);
    if (!res) return "Control plane URL is not configured.";
    // A wrong host also answers 404. Only the project lookup sends this code.
    const body = (await res.json().catch(() => null)) as { code?: unknown } | null;
    if (res.status === 404 && body?.code === "not_found") return null;
    return `Control plane returned an unexpected HTTP ${res.status}.`;
  } catch (err) {
    return err instanceof Error ? err.message : "Control plane lookup failed.";
  }
}

export async function getProjectConfig(
  slug: string,
  env: ControlPlaneEnv & Pick<LiveEnv, "DURANGO_LIVE_STATIC_PROJECTS_JSON">,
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

  const res = await requestProject(normalizedSlug, env, opts?.fetchImpl ?? fetch);
  if (!res) return null;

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
  const effectiveTtlMs =
    opts?.ttlMs ?? (config.isAnonymous ? PREVIEW_CONFIG_CACHE_TTL_MS : DEFAULT_CONFIG_CACHE_TTL_MS);
  setPositiveConfigCacheEntry(normalizedSlug, config, nowMs, effectiveTtlMs);
  return config;
}
