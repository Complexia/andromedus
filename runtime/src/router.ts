import { advertisePreview, regionalPreview } from "./regional-preview";
import { PreviewTiming, type HubTiming, type PreviewSource } from "./preview-timing";
import { localPreview, PREVIEW_HEADER } from "./preview-access";
import { checkStreamRoute, issueStreamSession, type StreamRouteClaim } from "./stream-session";
import { applyGrant, closeScopedHubs, rememberRing, scopedHub, scopedTopics, socketHub } from "./managed-scopes";
import { closeDocHubs, documentRequest, openDocument, refuseSocket } from "./docs-routes";
import { DOC_CLOSE, DOC_MAX_MESSAGE_BYTES } from "./doc-engine";
import { meter, type MeterRequest } from "./account-usage";
import { mintClientToken } from "./client-tokens";
import {
  buildCorsHeaders,
  isOriginAllowed,
  serializeCachePrincipal,
  timingSafeEqualStrings,
  verifyApiKey,
  verifyConsoleObsJwt,
  verifyHmacToken,
  verifyJwt,
} from "./auth";
import {
  buildRuntimeContext,
  getCachedProjectConfig,
  cachedPreviewRoute,
  rememberPreviewRoute,
  mayRestorePreview,
  getProjectConfig,
  invalidateProjectConfig,
  probeControlPlane,
} from "./config-store";
import { hostingRequest, isHostedOrigin, refreshHostedShadow, revokeHosting } from "./hosting";
import { MAX_PUBLISH_BATCH_ITEMS, validateQueueName, validateWorkflowId, type ExportedDeployment } from "./hub-core";
import { TIER_REQUESTS_PER_MINUTE } from "./limits";
import { functionsDisabled, previewsDisabled } from "./hosted-budgets";
import {
  listPossibleProjectHubs,
  projectHubObjectName,
  resolveBoundedHubForKey,
  resolveHubName,
  validateProjectId,
} from "./sharding";
import {
  INTERNAL_BASE_URL_HEADER,
  INTERNAL_CONSOLE_OBSERVER_HEADER,
  INTERNAL_CONTEXT_HEADER,
  INTERNAL_SECRET_AUTHED_HEADER,
  INTERNAL_SUBPROTOCOL_HEADER,
  INTERNAL_USER_HEADER,
  LiveError,
  WS_SUBPROTOCOL_AUTH_PREFIX,
  WS_SUBPROTOCOL_PK_PREFIX,
  WS_SUBPROTOCOL_V1,
  type LiveEnv,
  type LiveProjectConfig,
  type LiveUser,
} from "./types";

export interface WorkerDeps {
  fetchImpl?: typeof fetch;
  now?: () => number;
}

const SLUG_RE = /^[a-z0-9][a-z0-9-]{0,62}$/;

function jsonWithCors(
  body: unknown,
  status: number,
  corsHeaders?: Headers,
  extraHeaders?: Record<string, string>,
): Response {
  const headers = new Headers(corsHeaders);
  headers.set("content-type", "application/json");
  headers.set("cache-control", "no-store");
  if (extraHeaders) {
    for (const [k, v] of Object.entries(extraHeaders)) {
      headers.set(k, v);
    }
  }
  return new Response(JSON.stringify(body), { status, headers });
}

function attachCorsToResponse(response: Response, corsHeaders: Headers): Response {
  // Never clone a 101 WebSocket upgrade response
  if (response.status === 101) return response;
  const headers = new Headers(response.headers);
  corsHeaders.forEach((value, key) => {
    headers.set(key, value);
  });
  if (!headers.has("cache-control")) {
    headers.set("cache-control", "no-store");
  }
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}

function projectBaseUrl(url: URL, route: ParsedProjectRoute, project: LiveProjectConfig): string {
  if (route.via === "path") {
    return `${url.origin}/v1/projects/${encodeURIComponent(project.slug)}`;
  }
  return url.origin;
}

function extractBearerToken(request: Request): string | null {
  const authHeader = request.headers.get("authorization");
  if (!authHeader) return null;
  const match = /^Bearer\s+(.+)$/i.exec(authHeader.trim());
  return match?.[1]?.trim() || null;
}

export interface ParsedProjectRoute {
  slug: string;
  subpath: string;
  via: "path" | "subdomain";
}

function safeDecodeUriComponent(raw: string): string | null {
  try {
    return decodeURIComponent(raw);
  } catch {
    return null;
  }
}

function decodePathParamOrThrow(raw: string): string {
  const decoded = safeDecodeUriComponent(raw);
  if (decoded === null) {
    throw new LiveError("not_found", "Malformed URI path segment.", 404);
  }
  return decoded;
}

export function parseProjectRoute(url: URL, liveDomain?: string): ParsedProjectRoute | null {
  // 1. Path-routed: /v1/projects/:slug/...
  const pathMatch = /^\/v1\/projects\/([^/]+)(\/.*)?$/.exec(url.pathname);
  if (pathMatch) {
    const decodedSlug = safeDecodeUriComponent(pathMatch[1]!);
    if (decodedSlug === null) return null;
    const slug = decodedSlug.trim().toLowerCase();
    const subpath = pathMatch[2] && pathMatch[2].length > 0 ? pathMatch[2] : "/";
    if (!SLUG_RE.test(slug)) return null;
    return { slug, subpath, via: "path" };
  }

  // 2. Subdomain-routed: <slug>.<LIVE_DOMAIN>/...
  const normalizedDomain = liveDomain?.trim().toLowerCase().replace(/^\.+/, "");
  if (normalizedDomain) {
    const host = url.hostname.toLowerCase();
    const suffix = `.${normalizedDomain}`;
    if (host.endsWith(suffix) && host.length > suffix.length) {
      const slug = host.slice(0, -suffix.length);
      if (!slug.includes(".") && SLUG_RE.test(slug)) {
        return { slug, subpath: url.pathname || "/", via: "subdomain" };
      }
    }
  }

  return null;
}

const RATE_LIMIT_WINDOW_MS = 60_000;
const UNKNOWN_SLUG_LIMIT_PER_MIN = 60;
const PUBLIC_DOWNLOAD_LIMIT_PER_MIN = 300;
const MAX_RATE_WINDOW_ENTRIES = 10_000;
const MAX_INVALIDATE_TOPICS = 100;
const FANOUT_BATCH_SIZE = 16;
const DEFAULT_MAX_JSON_BODY_BYTES = 1024 * 1024;
const MAX_JSON_BODY_CEILING_BYTES = 4 * 1024 * 1024;
const MAX_SINGLE_UPLOAD_BYTES = 50 * 1024 * 1024;
const projectRateWindows = new Map<string, { windowStart: number; count: number }>();
const keyRefreshWindows = new Map<string, { windowStart: number; count: number }>();
const unknownSlugRateWindows = new Map<string, { windowStart: number; count: number }>();
const publicDownloadRateWindows = new Map<string, { windowStart: number; count: number }>();
const publicDownloadProjectWindows = new Map<string, { windowStart: number; count: number }>();

const PUBLIC_DOWNLOAD_PROJECT_LIMITS_PER_MIN: Record<string, number> = {
  sandbox: 600,
  free: 1_200,
  payg: 3_000,
  pro: 12_000,
  scale: 60_000,
};

export function resetProjectRateLimits(): void {
  projectRateWindows.clear();
  unknownSlugRateWindows.clear();
  keyRefreshWindows.clear();
  publicDownloadRateWindows.clear();
  publicDownloadProjectWindows.clear();
  resetRouterEdgeState();
}

// ---------------------------------------------------------------------------
// Router-Level Singleflight + Linearizable Edge L1 Read Cache + Shard Sync
// ---------------------------------------------------------------------------

interface FnInvokeRpcResult {
  needsDeployment?: true;
  status: number;
  json: string;
  cacheable?: boolean;
  edgeCache?: { ttlSec: number; swrSec?: number };
  tables?: string[];
  release?: string;
  wsActive?: boolean;
  commitSeq?: number;
}

type PreviewRpc<Kind extends string> = (
  project: LiveProjectConfig,
  kind: Kind,
  call: Record<string, unknown>,
  user: LiveUser | null,
  server: boolean,
  baseUrl: string,
  inlineJson: boolean,
  trace: boolean,
) => Promise<Response | { status: number; json: string; timing?: HubTiming }>;

type HubRpcStub = DurableObjectStub & {
  previewInvokeRpc?: PreviewRpc<"query" | "compute" | "mutation" | "action">;
  fnInvokeRpc?: (
    context: ReturnType<typeof buildRuntimeContext>,
    kind: "query" | "mutation" | "action",
    call: Record<string, unknown>,
    user: LiveUser | null,
    server: boolean,
    baseUrl: string,
  ) => Promise<FnInvokeRpcResult>;
  recordEdgeHitsRpc?: (
    context: ReturnType<typeof buildRuntimeContext>,
    count: number,
    flush?: boolean,
  ) => Promise<void>;
  getDeploymentReleaseRpc?: (
    context: ReturnType<typeof buildRuntimeContext>,
  ) => Promise<{ release: string; deploymentEpoch: number } | null>;
  exportDeploymentRpc?: (
    context: ReturnType<typeof buildRuntimeContext>,
  ) => Promise<ExportedDeployment | null>;
  syncDeploymentRpc?: (
    context: ReturnType<typeof buildRuntimeContext>,
    payload: ExportedDeployment,
  ) => Promise<{ ok: true; synced: boolean; release: string; deploymentEpoch?: number; stale?: boolean }>;
};

const EDGE_CACHE_MAX_ENTRIES = 512;
const EDGE_CACHE_MAX_BYTES = 2 * 1024 * 1024;
const EDGE_CACHE_MAX_ENTRY_BYTES = 256 * 1024;
const EDGE_CACHE_TTL_MS = 250;
const EDGE_HITS_FLUSH_THRESHOLD = 1_024;
const EDGE_WS_SUPPRESS_MS = 2_000;
const RECENT_BILLED_HUB_TTL_MS = 5_000;
const MAX_RECENT_BILLED_HUBS = 64;

interface EdgeQueryCacheEntry {
  status: number;
  json: string;
  cachedAt: number;
  size: number;
  hubKey: string;
  wsActive: boolean;
  tables?: string[];
  release?: string;
  commitSeq?: number;
}

class EdgeQueryCache {
  private readonly entries = new Map<string, EdgeQueryCacheEntry>();
  private readonly byHub = new Map<string, Set<string>>();
  private totalBytes = 0;

  get size(): number {
    return this.entries.size;
  }

  get(key: string, nowMs: number, ttlMs = EDGE_CACHE_TTL_MS): EdgeQueryCacheEntry | undefined {
    const entry = this.entries.get(key);
    if (!entry) return undefined;
    if (nowMs - entry.cachedAt > ttlMs) {
      this.delete(key);
      return undefined;
    }
    // LRU touch
    this.entries.delete(key);
    this.entries.set(key, entry);
    return entry;
  }

  set(key: string, entry: EdgeQueryCacheEntry): void {
    if (entry.size > EDGE_CACHE_MAX_ENTRY_BYTES) return;
    if (this.entries.has(key)) {
      this.delete(key);
    }
    while (
      this.entries.size >= EDGE_CACHE_MAX_ENTRIES ||
      this.totalBytes + entry.size > EDGE_CACHE_MAX_BYTES
    ) {
      const oldestKey = this.entries.keys().next().value;
      if (oldestKey === undefined) break;
      this.delete(oldestKey);
    }
    this.entries.set(key, entry);
    this.totalBytes += entry.size;
    let hubSet = this.byHub.get(entry.hubKey);
    if (!hubSet) {
      hubSet = new Set();
      this.byHub.set(entry.hubKey, hubSet);
    }
    hubSet.add(key);
  }

  delete(key: string): void {
    const entry = this.entries.get(key);
    if (!entry) return;
    this.entries.delete(key);
    this.totalBytes = Math.max(0, this.totalBytes - entry.size);
    const hubSet = this.byHub.get(entry.hubKey);
    if (hubSet) {
      hubSet.delete(key);
      if (hubSet.size === 0) this.byHub.delete(entry.hubKey);
    }
  }

  invalidateHub(hubKey: string): void {
    const hubSet = this.byHub.get(hubKey);
    if (!hubSet) return;
    for (const key of hubSet) {
      const entry = this.entries.get(key);
      if (entry) {
        this.entries.delete(key);
        this.totalBytes = Math.max(0, this.totalBytes - entry.size);
      }
    }
    this.byHub.delete(hubKey);
  }

  invalidateProject(projectId: string): void {
    const prefix = `${projectId}\0`;
    for (const hubKey of [...this.byHub.keys()]) {
      if (hubKey.startsWith(prefix)) {
        this.invalidateHub(hubKey);
      }
    }
  }

  clear(): void {
    this.entries.clear();
    this.byHub.clear();
    this.totalBytes = 0;
  }
}

interface PendingEdgeHits {
  project: LiveProjectConfig;
  hub: string;
  count: number;
}

const edgeQueryCache = new EdgeQueryCache();
const hubGeneration = new Map<string, number>();
const wsActiveUntil = new Map<string, number>();
const pendingEdgeHits = new Map<string, PendingEdgeHits>();
const recentlyBilledEdgeHubs = new Map<
  string,
  { project: LiveProjectConfig; hub: string; at: number }
>();

const SHARD_SYNC_META_TTL_MS = 60_000;
const MAX_SHARD_SYNC_CACHE_ENTRIES = 1024;
const MAX_WS_ACTIVE_ENTRIES = 4096;

const projectGlobalRelease = new Map<string, { release: string; deploymentEpoch: number; cachedAt: number }>();
const projectGlobalDeployment = new Map<string, { deployment: ExportedDeployment; cachedAt: number }>();
const syncedShardRelease = new Map<string, { release: string; deploymentEpoch: number; cachedAt: number }>();

function setBoundedMapEntry<V>(map: Map<string, V>, key: string, value: V, maxEntries: number): void {
  if (map.has(key)) {
    map.delete(key);
  } else if (map.size >= maxEntries) {
    const oldest = map.keys().next().value;
    if (oldest !== undefined) map.delete(oldest);
  }
  map.set(key, value);
}

export function resetRouterEdgeState(): void {
  edgeQueryCache.clear();
  hubGeneration.clear();
  wsActiveUntil.clear();
  pendingEdgeHits.clear();
  recentlyBilledEdgeHubs.clear();
  projectGlobalRelease.clear();
  projectGlobalDeployment.clear();
  syncedShardRelease.clear();
}

function edgeHubKey(projectId: string, hub: string): string {
  return `${projectId}\0${hub}`;
}

function getHubGeneration(hubKey: string): number {
  return hubGeneration.get(hubKey) ?? 0;
}

function bumpHubGeneration(hubKey: string): number {
  const next = (hubGeneration.get(hubKey) ?? 0) + 1;
  if (hubGeneration.size >= 4096 && !hubGeneration.has(hubKey)) {
    const oldest = hubGeneration.keys().next().value;
    if (oldest !== undefined) hubGeneration.delete(oldest);
  }
  hubGeneration.set(hubKey, next);
  return next;
}

function invalidateEdgeCacheForHub(projectId: string, hub: string): void {
  const hubKey = edgeHubKey(projectId, hub);
  bumpHubGeneration(hubKey);
  edgeQueryCache.invalidateHub(hubKey);
}

function invalidateEdgeCacheForProject(projectId: string): void {
  const prefix = `${projectId}\0`;
  for (const hubKey of hubGeneration.keys()) {
    if (hubKey.startsWith(prefix)) {
      bumpHubGeneration(hubKey);
    }
  }
  edgeQueryCache.invalidateProject(projectId);
}

function trackRecentBilledEdgeHub(
  hubKey: string,
  project: LiveProjectConfig,
  hub: string,
  nowMs: number,
): void {
  if (recentlyBilledEdgeHubs.size >= MAX_RECENT_BILLED_HUBS && !recentlyBilledEdgeHubs.has(hubKey)) {
    for (const [k, v] of recentlyBilledEdgeHubs) {
      if (nowMs - v.at > RECENT_BILLED_HUB_TTL_MS) recentlyBilledEdgeHubs.delete(k);
    }
    if (recentlyBilledEdgeHubs.size >= MAX_RECENT_BILLED_HUBS) {
      const oldest = recentlyBilledEdgeHubs.keys().next().value;
      if (oldest !== undefined) recentlyBilledEdgeHubs.delete(oldest);
    }
  }
  recentlyBilledEdgeHubs.set(hubKey, { project, hub, at: nowMs });
}

function recordPendingEdgeHit(
  env: LiveEnv,
  project: LiveProjectConfig,
  hub: string,
  nowMs: number,
  ctx?: ExecutionContext,
): void {
  const hubKey = edgeHubKey(project.id, hub);
  trackRecentBilledEdgeHub(hubKey, project, hub, nowMs);
  let entry = pendingEdgeHits.get(hubKey);
  if (!entry) {
    entry = { project, hub, count: 0 };
    pendingEdgeHits.set(hubKey, entry);
  }
  entry.project = project;
  entry.count += 1;
  // Flush edge cache hits only at high-volume thresholds or on explicit write/usage flushes.
  // Never spawn short debounce timers that wake idle Durable Objects for tiny hit counts.
  if (entry.count >= EDGE_HITS_FLUSH_THRESHOLD) {
    const flushPromise = flushEdgeHitsForKey(env, hubKey, false);
    if (ctx && typeof ctx.waitUntil === "function") {
      ctx.waitUntil(flushPromise);
    } else {
      void flushPromise;
    }
  }
}

async function flushEdgeHitsForKey(
  env: LiveEnv,
  hubKey: string,
  forceFlushBatch = false,
): Promise<void> {
  const entry = pendingEdgeHits.get(hubKey);
  if (!entry) {
    if (forceFlushBatch) {
      const recent = recentlyBilledEdgeHubs.get(hubKey);
      if (recent) {
        recentlyBilledEdgeHubs.delete(hubKey);
        const stub = getHubStub(env, recent.project, recent.hub) as HubRpcStub;
        if (typeof stub.recordEdgeHitsRpc === "function") {
          try {
            await stub.recordEdgeHitsRpc(cachedRuntimeContext(recent.project, recent.hub), 0, true);
          } catch {
            // Best-effort flush
          }
        }
      }
    }
    return;
  }

  // Atomically claim and zero pending count synchronously so concurrent requests
  // never share a cross-request Promise (forbidden by Cloudflare workerd).
  const count = entry.count;
  entry.count = 0;
  if (entry.count === 0 && pendingEdgeHits.get(hubKey) === entry) {
    pendingEdgeHits.delete(hubKey);
  }
  if (count <= 0 && !forceFlushBatch) {
    return;
  }
  const stub = getHubStub(env, entry.project, entry.hub) as HubRpcStub;
  if (typeof stub.recordEdgeHitsRpc !== "function") {
    return;
  }
  try {
    await stub.recordEdgeHitsRpc(cachedRuntimeContext(entry.project, entry.hub), count, forceFlushBatch);
  } catch {
    // Best-effort settlement; do not re-credit to avoid double-billing if DO committed
  }
  if (forceFlushBatch) {
    recentlyBilledEdgeHubs.delete(hubKey);
  }
}

async function flushEdgeHitsForHub(
  env: LiveEnv,
  projectId: string,
  hub: string,
  forceFlushBatch = false,
): Promise<void> {
  const hubKey = edgeHubKey(projectId, hub);
  if (!pendingEdgeHits.has(hubKey) && !(forceFlushBatch && recentlyBilledEdgeHubs.has(hubKey))) {
    return;
  }
  await flushEdgeHitsForKey(env, hubKey, forceFlushBatch);
}

async function flushEdgeHitsForProject(
  env: LiveEnv,
  projectId: string,
  forceFlushBatch = false,
): Promise<void> {
  const prefix = `${projectId}\0`;
  const keys = new Set<string>();
  for (const k of pendingEdgeHits.keys()) {
    if (k.startsWith(prefix)) keys.add(k);
  }
  if (forceFlushBatch) {
    for (const k of recentlyBilledEdgeHubs.keys()) {
      if (k.startsWith(prefix)) keys.add(k);
    }
  }
  if (keys.size === 0) return;
  await Promise.all([...keys].map((k) => flushEdgeHitsForKey(env, k, forceFlushBatch)));
}

async function flushEdgeHitsForOwner(
  env: LiveEnv,
  owner: string,
  forceFlushBatch = false,
): Promise<void> {
  const keys = new Set<string>();
  for (const [k, entry] of pendingEdgeHits.entries()) {
    if (entry.project.account?.owner === owner) keys.add(k);
  }
  if (forceFlushBatch) {
    for (const [k, entry] of recentlyBilledEdgeHubs.entries()) {
      if (entry.project.account?.owner === owner) keys.add(k);
    }
  }
  if (keys.size === 0) return;
  await Promise.all([...keys].map((k) => flushEdgeHitsForKey(env, k, forceFlushBatch)));
}

async function fetchGlobalDeploymentRelease(
  env: LiveEnv,
  project: LiveProjectConfig,
): Promise<{ release: string; deploymentEpoch: number } | null | undefined> {
  const globalStub = getHubStub(env, project, "global") as HubRpcStub;
  if (typeof globalStub.getDeploymentReleaseRpc === "function") {
    return await globalStub.getDeploymentReleaseRpc(cachedRuntimeContext(project, "global"));
  }
  return undefined;
}

function onProjectDeploymentChanged(projectId: string, release?: string | null, nowMs = Date.now()): void {
  if (release) {
    setBoundedMapEntry(
      projectGlobalRelease,
      projectId,
      { release, deploymentEpoch: 0, cachedAt: nowMs },
      MAX_SHARD_SYNC_CACHE_ENTRIES,
    );
  } else {
    projectGlobalRelease.delete(projectId);
  }
  projectGlobalDeployment.delete(projectId);
  const prefix = `${projectId}\0`;
  for (const key of [...syncedShardRelease.keys()]) {
    if (key.startsWith(prefix)) syncedShardRelease.delete(key);
  }
  invalidateEdgeCacheForProject(projectId);
}

async function fetchGlobalDeployment(
  env: LiveEnv,
  project: LiveProjectConfig,
): Promise<ExportedDeployment | null> {
  const globalStub = getHubStub(env, project, "global") as HubRpcStub;
  if (typeof globalStub.exportDeploymentRpc === "function") {
    return await globalStub.exportDeploymentRpc(cachedRuntimeContext(project, "global"));
  }
  const res = await forwardRpc(
    env,
    project,
    "global",
    "GET",
    "/__live/fn/export-deployment",
    undefined,
    { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
  );
  if (!res.ok) return null;
  const body = (await res.json().catch(() => null)) as { deployment?: ExportedDeployment | null } | null;
  return body?.deployment ?? null;
}

async function pushDeploymentToShard(
  env: LiveEnv,
  project: LiveProjectConfig,
  hub: string,
  deployment: ExportedDeployment,
): Promise<{ ok: boolean; synced?: boolean; release?: string; deploymentEpoch?: number; stale?: boolean }> {
  const shardStub = getHubStub(env, project, hub) as HubRpcStub;
  if (typeof shardStub.syncDeploymentRpc === "function") {
    const out = await shardStub.syncDeploymentRpc(cachedRuntimeContext(project, hub), deployment);
    return {
      ok: Boolean(out?.ok),
      synced: out?.synced,
      release: out?.release,
      deploymentEpoch: out?.deploymentEpoch,
      stale: out?.stale,
    };
  }
  const res = await forwardRpc(
    env,
    project,
    hub,
    "POST",
    "/__live/fn/sync-deployment",
    deployment,
    { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
  );
  if (!res.ok) return { ok: false };
  const body = (await res.json().catch(() => null)) as {
    ok?: boolean;
    synced?: boolean;
    release?: string;
    deploymentEpoch?: number;
    stale?: boolean;
  } | null;
  return {
    ok: body?.ok ?? true,
    synced: body?.synced,
    release: body?.release,
    deploymentEpoch: body?.deploymentEpoch,
    stale: body?.stale,
  };
}

function getActiveSyncedShards(projectId: string): string[] {
  const prefix = `${projectId}\0`;
  const shards: string[] = [];
  for (const key of syncedShardRelease.keys()) {
    if (key.startsWith(prefix)) {
      const hub = key.slice(prefix.length);
      if (hub && hub !== "global") shards.push(hub);
    }
  }
  return shards;
}

function pushDeploymentToActiveShards(
  env: LiveEnv,
  project: LiveProjectConfig,
  shards: string[],
  nowMs: number,
  ctx?: ExecutionContext,
): void {
  if (!shards.length || functionsDisabled(env)) return;
  const run = (async () => {
    const deployment = await fetchGlobalDeployment(env, project);
    if (!deployment) return;
    const epoch = typeof deployment.deploymentEpoch === "number" ? deployment.deploymentEpoch : 0;
    setBoundedMapEntry(projectGlobalRelease, project.id, { release: deployment.release, deploymentEpoch: epoch, cachedAt: nowMs }, MAX_SHARD_SYNC_CACHE_ENTRIES);
    setBoundedMapEntry(projectGlobalDeployment, project.id, { deployment, cachedAt: nowMs }, MAX_SHARD_SYNC_CACHE_ENTRIES);
    await Promise.allSettled(shards.slice(0, 16).map(async (hub) => {
      const pushed = await pushDeploymentToShard(env, project, hub, deployment);
      if (pushed.ok && !pushed.stale) {
        setBoundedMapEntry(
          syncedShardRelease,
          edgeHubKey(project.id, hub),
          { release: deployment.release, deploymentEpoch: epoch, cachedAt: nowMs },
          MAX_SHARD_SYNC_CACHE_ENTRIES,
        );
      }
    }));
  })().catch(() => {});
  if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(run);
}

function rememberShardRelease(projectId: string, hub: string, release: string | undefined, nowMs: number): void {
  if (!release || hub === "global") return;
  const shardKey = edgeHubKey(projectId, hub);
  if (!syncedShardRelease.has(shardKey)) {
    setBoundedMapEntry(
      syncedShardRelease,
      shardKey,
      { release, deploymentEpoch: 0, cachedAt: nowMs },
      MAX_SHARD_SYNC_CACHE_ENTRIES,
    );
  }
}

async function maybePreSyncShard(
  env: LiveEnv,
  project: LiveProjectConfig,
  hub: string,
  nowMs: number,
): Promise<void> {
  if (hub === "global" || functionsDisabled(env)) return;
  const shardKey = edgeHubKey(project.id, hub);
  const knownGlobal = projectGlobalRelease.get(project.id);
  const knownShard = syncedShardRelease.get(shardKey);
  // Cold isolate fast path: route directly to the shard (1 DO hop) and pull on 404 mismatch.
  if (!knownGlobal && !knownShard) return;
  await ensureShardSynced(env, project, hub, nowMs);
}

async function ensureShardSynced(
  env: LiveEnv,
  project: LiveProjectConfig,
  hub: string,
  nowMs: number,
  forceRefresh = false,
): Promise<void> {
  if (hub === "global" || functionsDisabled(env)) return;
  const shardKey = edgeHubKey(project.id, hub);

  let knownGlobal = projectGlobalRelease.get(project.id);
  if (knownGlobal && nowMs - knownGlobal.cachedAt > SHARD_SYNC_META_TTL_MS) {
    projectGlobalRelease.delete(project.id);
    knownGlobal = undefined;
  }
  const knownShard = forceRefresh ? undefined : syncedShardRelease.get(shardKey);

  if (!forceRefresh && knownGlobal && knownShard && knownShard.release === knownGlobal.release) {
    return;
  }

  // When we already know this shard's release, check lightweight release metadata
  // from global before exporting the full (up to 768 KiB) bundle.
  if (!forceRefresh && !knownGlobal && knownShard) {
    const meta = await fetchGlobalDeploymentRelease(env, project);
    if (meta === null) return;
    if (meta !== undefined) {
      knownGlobal = { release: meta.release, deploymentEpoch: meta.deploymentEpoch, cachedAt: nowMs };
      setBoundedMapEntry(
        projectGlobalRelease,
        project.id,
        knownGlobal,
        MAX_SHARD_SYNC_CACHE_ENTRIES,
      );
      if (
        knownShard.release === meta.release &&
        (knownShard.deploymentEpoch === 0 || knownShard.deploymentEpoch === meta.deploymentEpoch)
      ) {
        knownShard.cachedAt = nowMs;
        knownShard.deploymentEpoch = meta.deploymentEpoch;
        return;
      }
    }
  }

  let cachedDep = projectGlobalDeployment.get(project.id);
  if (cachedDep && nowMs - cachedDep.cachedAt > SHARD_SYNC_META_TTL_MS) {
    projectGlobalDeployment.delete(project.id);
    cachedDep = undefined;
  }

  let deployment = forceRefresh ? undefined : cachedDep?.deployment;
  if (!deployment || !knownGlobal || deployment.release !== knownGlobal.release) {
    const exported = await fetchGlobalDeployment(env, project);
    if (!exported) return;
    deployment = exported;
    const epoch = typeof exported.deploymentEpoch === "number" ? exported.deploymentEpoch : 0;
    setBoundedMapEntry(
      projectGlobalRelease,
      project.id,
      { release: exported.release, deploymentEpoch: epoch, cachedAt: nowMs },
      MAX_SHARD_SYNC_CACHE_ENTRIES,
    );
    setBoundedMapEntry(
      projectGlobalDeployment,
      project.id,
      { deployment: exported, cachedAt: nowMs },
      MAX_SHARD_SYNC_CACHE_ENTRIES,
    );
  }
  if (!forceRefresh && knownShard && knownShard.release === deployment.release) {
    knownShard.cachedAt = nowMs;
    return;
  }
  const pushed = await pushDeploymentToShard(env, project, hub, deployment);
  if (pushed.ok) {
    if (pushed.stale || (pushed.release && pushed.release !== deployment.release)) {
      // Shard is already on a newer release than this isolate's cached metadata.
      // Drop stale isolate-local global release/deployment cache immediately.
      projectGlobalRelease.delete(project.id);
      projectGlobalDeployment.delete(project.id);
      if (pushed.release) {
        setBoundedMapEntry(
          syncedShardRelease,
          shardKey,
          { release: pushed.release, deploymentEpoch: pushed.deploymentEpoch ?? 0, cachedAt: nowMs },
          MAX_SHARD_SYNC_CACHE_ENTRIES,
        );
      } else {
        syncedShardRelease.delete(shardKey);
      }
      invalidateEdgeCacheForHub(project.id, hub);
      return;
    }
    setBoundedMapEntry(
      syncedShardRelease,
      shardKey,
      {
        release: deployment.release,
        deploymentEpoch: typeof deployment.deploymentEpoch === "number" ? deployment.deploymentEpoch : 0,
        cachedAt: nowMs,
      },
      MAX_SHARD_SYNC_CACHE_ENTRIES,
    );
    if (pushed.synced !== false) {
      invalidateEdgeCacheForHub(project.id, hub);
    }
  }
}

function buildFnJsonResponse(
  json: string,
  status: number,
  origin: string | null,
  allowedOrigins: string[],
  corsHeaders: Headers,
): Response {
  if (!origin && allowedOrigins.length === 0) {
    return new Response(json, {
      status,
      headers: { "content-type": "application/json", "cache-control": "no-store" },
    });
  }
  const headers = new Headers(corsHeaders);
  headers.set("content-type", "application/json");
  headers.set("cache-control", "no-store");
  return new Response(json, { status, headers });
}

function evictRateWindowMap(
  map: Map<string, { windowStart: number; count: number }>,
  keyToInsert: string,
  nowMs: number,
): void {
  if (map.size < MAX_RATE_WINDOW_ENTRIES || map.has(keyToInsert)) return;
  for (const [k, v] of map) {
    if (nowMs - v.windowStart >= RATE_LIMIT_WINDOW_MS) {
      map.delete(k);
    }
  }
  while (map.size >= MAX_RATE_WINDOW_ENTRIES) {
    const oldestKey = map.keys().next().value;
    if (oldestKey === undefined) break;
    map.delete(oldestKey);
  }
}

function maxJsonBytesForProject(project?: LiveProjectConfig): number {
  if (!project) return DEFAULT_MAX_JSON_BODY_BYTES;
  return Math.min(MAX_JSON_BODY_CEILING_BYTES, Math.max(256 * 1024, project.limits.maxPayloadBytes * 4));
}

function normalizeEdgeIpForRateLimit(raw: string): string {
  let value = raw.trim().toLowerCase();
  if (!value) return "unknown";
  if (value.startsWith("[")) {
    const close = value.indexOf("]");
    if (close > 1) value = value.slice(1, close);
  }
  const zoneIdx = value.indexOf("%");
  if (zoneIdx !== -1) value = value.slice(0, zoneIdx);
  value = value.replace(/^::ffff:(?=(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?$)/, "");
  const ipv4Port = /^((?:\d{1,3}\.){3}\d{1,3}):\d+$/.exec(value);
  if (ipv4Port) value = ipv4Port[1]!;
  if (/^(?:\d{1,3}\.){3}\d{1,3}$/.test(value)) {
    return `v4:${value}`;
  }
  if (value.includes(":")) {
    let addr = value;
    const lastColon = addr.lastIndexOf(":");
    if (lastColon !== -1 && addr.slice(lastColon + 1).includes(".")) {
      const octets = addr.slice(lastColon + 1).split(".").map(Number);
      if (octets.length === 4 && octets.every((n) => Number.isInteger(n) && n >= 0 && n <= 255)) {
        const hi = ((octets[0]! << 8) | octets[1]!).toString(16);
        const lo = ((octets[2]! << 8) | octets[3]!).toString(16);
        addr = `${addr.slice(0, lastColon + 1)}${hi}:${lo}`;
      }
    }
    const halves = addr.split("::");
    if (halves.length <= 2) {
      const left = halves[0] ? halves[0].split(":").filter(Boolean) : [];
      const right = halves.length === 2 && halves[1] ? halves[1].split(":").filter(Boolean) : [];
      const missing = halves.length === 2 ? 8 - (left.length + right.length) : 0;
      if (missing >= 0) {
        const groups = [...left, ...Array.from({ length: missing }, () => "0"), ...right];
        if (groups.length === 8 && groups.every((g) => /^[0-9a-f]{1,4}$/.test(g))) {
          const padded = groups.map((g) => g.padStart(4, "0"));
          if (
            padded[0] === "0000" &&
            padded[1] === "0000" &&
            padded[2] === "0000" &&
            padded[3] === "0000" &&
            padded[4] === "0000" &&
            padded[5] === "ffff"
          ) {
            const hi = parseInt(padded[6]!, 16);
            const lo = parseInt(padded[7]!, 16);
            return `v4:${(hi >> 8) & 0xff}.${hi & 0xff}.${(lo >> 8) & 0xff}.${lo & 0xff}`;
          }
          return `v6:${padded[0]}:${padded[1]}:${padded[2]}:${padded[3]}::/64`;
        }
      }
    }
  }
  return value;
}

function extractEdgeClientIp(request: Request): string {
  const cf = request.headers.get("cf-connecting-ip")?.trim();
  if (cf) return normalizeEdgeIpForRateLimit(cf);
  const real = request.headers.get("x-real-ip")?.trim();
  if (real) return normalizeEdgeIpForRateLimit(real);
  const xff = request.headers.get("x-forwarded-for");
  if (xff) {
    const first = xff.split(",")[0]?.trim();
    if (first) return normalizeEdgeIpForRateLimit(first);
  }
  return "unknown";
}

function checkUnknownSlugRateLimit(
  clientIp: string,
  nowMs: number,
): { allowed: true } | { allowed: false; retryAfterSeconds: number } {
  const existing = unknownSlugRateWindows.get(clientIp);
  if (!existing || nowMs - existing.windowStart >= RATE_LIMIT_WINDOW_MS) {
    return { allowed: true };
  }
  if (existing.count >= UNKNOWN_SLUG_LIMIT_PER_MIN) {
    const retryAfterSeconds = Math.max(1, Math.ceil((existing.windowStart + RATE_LIMIT_WINDOW_MS - nowMs) / 1000));
    return { allowed: false, retryAfterSeconds };
  }
  return { allowed: true };
}

function recordUnknownSlugMiss(clientIp: string, nowMs: number): void {
  const existing = unknownSlugRateWindows.get(clientIp);
  if (!existing || nowMs - existing.windowStart >= RATE_LIMIT_WINDOW_MS) {
    evictRateWindowMap(unknownSlugRateWindows, clientIp, nowMs);
    unknownSlugRateWindows.set(clientIp, { windowStart: nowMs, count: 1 });
  } else {
    existing.count += 1;
  }
}

function checkPublicDownloadRateLimit(
  project: LiveProjectConfig,
  clientIp: string,
  nowMs: number,
): { allowed: true } | { allowed: false; limit: number; scope: "ip" | "project"; retryAfterSeconds: number } {
  const key = `${project.id}:${clientIp}`;
  const existing = publicDownloadRateWindows.get(key);
  if (!existing || nowMs - existing.windowStart >= RATE_LIMIT_WINDOW_MS) {
    evictRateWindowMap(publicDownloadRateWindows, key, nowMs);
    publicDownloadRateWindows.set(key, { windowStart: nowMs, count: 1 });
  } else if (existing.count >= PUBLIC_DOWNLOAD_LIMIT_PER_MIN) {
    const retryAfterSeconds = Math.max(1, Math.ceil((existing.windowStart + RATE_LIMIT_WINDOW_MS - nowMs) / 1000));
    return { allowed: false, limit: PUBLIC_DOWNLOAD_LIMIT_PER_MIN, scope: "ip", retryAfterSeconds };
  } else {
    existing.count += 1;
  }

  const bucketKey = project.isAnonymous ? "sandbox" : project.tier;
  const projectLimit = PUBLIC_DOWNLOAD_PROJECT_LIMITS_PER_MIN[bucketKey] ?? 1_200;
  const existingProj = publicDownloadProjectWindows.get(project.id);
  if (!existingProj || nowMs - existingProj.windowStart >= RATE_LIMIT_WINDOW_MS) {
    evictRateWindowMap(publicDownloadProjectWindows, project.id, nowMs);
    publicDownloadProjectWindows.set(project.id, { windowStart: nowMs, count: 1 });
    return { allowed: true };
  }
  if (existingProj.count >= projectLimit) {
    const retryAfterSeconds = Math.max(1, Math.ceil((existingProj.windowStart + RATE_LIMIT_WINDOW_MS - nowMs) / 1000));
    return { allowed: false, limit: projectLimit, scope: "project", retryAfterSeconds };
  }
  existingProj.count += 1;
  return { allowed: true };
}

function buildSanitizedDownloadSearch(url: URL): string {
  const allowedKeys = ["token", "hub", "shardKey", "download"] as const;
  const clean = new URLSearchParams();
  for (const key of allowedKeys) {
    const value = url.searchParams.get(key);
    if (value !== null) {
      clean.set(key, value);
    }
  }
  const serialized = clean.toString();
  return serialized ? `?${serialized}` : "";
}

function checkProjectRateLimit(
  project: LiveProjectConfig,
  nowMs: number,
): { allowed: true } | { allowed: false; limit: number; retryAfterSeconds: number } {
  const bucketKey = project.isAnonymous ? "sandbox" : project.tier;
  const limit = TIER_REQUESTS_PER_MINUTE[bucketKey] ?? TIER_REQUESTS_PER_MINUTE.free;
  const existing = projectRateWindows.get(project.id);
  if (!existing || nowMs - existing.windowStart >= RATE_LIMIT_WINDOW_MS) {
    evictRateWindowMap(projectRateWindows, project.id, nowMs);
    projectRateWindows.set(project.id, { windowStart: nowMs, count: 1 });
    return { allowed: true };
  }
  if (existing.count >= limit) {
    const retryAfterSeconds = Math.max(1, Math.ceil((existing.windowStart + RATE_LIMIT_WINDOW_MS - nowMs) / 1000));
    return { allowed: false, limit, retryAfterSeconds };
  }
  existing.count += 1;
  return { allowed: true };
}

function enforceProjectRateLimit(
  project: LiveProjectConfig,
  nowMs: number,
  corsHeaders: Headers,
): Response | null {
  if (project.unmetered) return null;
  const rateCheck = checkProjectRateLimit(project, nowMs);
  if (!rateCheck.allowed) {
    return jsonWithCors(
      {
        error: "limit_exceeded",
        message: `Project request rate limit exceeded (${rateCheck.limit} requests/min). Retry shortly or upgrade your plan at https://andromedus.dev.`,
      },
      429,
      corsHeaders,
      { "retry-after": String(rateCheck.retryAfterSeconds) },
    );
  }
  return null;
}

function extractWsCredentials(request: Request, url: URL): {
  publishableKey: string | null;
  token: string | null;
  offeredV1Subprotocol: boolean;
} {
  let publishableKey =
    url.searchParams.get("publishableKey")?.trim() ||
    request.headers.get("x-andromedus-publishable-key")?.trim() ||
    request.headers.get("x-durango-publishable-key")?.trim() ||
    null;
  let token = url.searchParams.get("token")?.trim() || extractBearerToken(request);
  let offeredV1Subprotocol = false;

  const protoHeader = request.headers.get("sec-websocket-protocol");
  if (protoHeader) {
    const protocols = protoHeader
      .split(",")
      .map((p) => p.trim())
      .filter(Boolean);
    for (const proto of protocols) {
      if (proto === WS_SUBPROTOCOL_V1) {
        offeredV1Subprotocol = true;
      } else if (proto.startsWith(WS_SUBPROTOCOL_PK_PREFIX)) {
        const value = proto.slice(WS_SUBPROTOCOL_PK_PREFIX.length).trim();
        if (value && !publishableKey) publishableKey = value;
      } else if (proto.startsWith(WS_SUBPROTOCOL_AUTH_PREFIX)) {
        const value = proto.slice(WS_SUBPROTOCOL_AUTH_PREFIX.length).trim();
        if (value && !token) token = value;
      }
    }
  }

  return { publishableKey, token, offeredV1Subprotocol };
}

async function readBoundedText(request: Request, maxBytes: number): Promise<string> {
  const contentLength = request.headers.get("content-length");
  if (contentLength) {
    const parsed = Number(contentLength);
    if (Number.isFinite(parsed) && parsed > maxBytes) {
      throw new LiveError(
        "payload_too_large",
        `Request body (${parsed} bytes) exceeds maximum allowed size (${maxBytes} bytes).`,
        413,
      );
    }
    if (Number.isInteger(parsed) && parsed >= 0 && parsed <= maxBytes) {
      const text = await request.text();
      if (text.length * 3 > maxBytes && new TextEncoder().encode(text).byteLength > maxBytes) {
        throw new LiveError(
          "payload_too_large",
          `Request body exceeds maximum allowed size (${maxBytes} bytes).`,
          413,
        );
      }
      return text;
    }
  }
  if (!request.body) {
    return "";
  }
  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value) continue;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => {});
        throw new LiveError(
          "payload_too_large",
          `Request body exceeds maximum allowed size (${maxBytes} bytes).`,
          413,
        );
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  if (total === 0) return "";
  const combined = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(combined);
}

async function readOptionalJsonObject(
  request: Request,
  maxBytes = DEFAULT_MAX_JSON_BODY_BYTES,
): Promise<Record<string, unknown>> {
  const text = await readBoundedText(request, maxBytes);
  if (!text.trim()) return {};
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new LiveError("invalid", "Request body must be valid JSON.");
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new LiveError("invalid", "Request body must be a JSON object.");
  }
  return parsed as Record<string, unknown>;
}

const PUBLIC_QUERY_CACHE_NAME = "andromedus-public-query-v2";

async function publicQueryCacheRequest(
  origin: string,
  projectId: string,
  configVersion: number,
  hub: string,
  fnPath: string,
  serializedArgs: string,
): Promise<Request> {
  // Opt-in public query responses are TTL-bounded across mutations, deploys, and rollbacks;
  // configVersion isolates entries across control-plane project config updates.
  const digest = await crypto.subtle.digest(
    "SHA-256",
    new TextEncoder().encode(`${projectId}\0${configVersion}\0${hub}\0${fnPath}\0${serializedArgs}`),
  );
  const hash = Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
  return new Request(new URL(`/__andromedus_public_query/${encodeURIComponent(projectId)}/${hash}`, origin).toString(), {
    method: "GET",
  });
}

function formatEdgeCacheControl(edgeCache: { ttlSec: number; swrSec?: number }): string {
  return edgeCache.swrSec
    ? `public, max-age=${edgeCache.ttlSec}, stale-while-revalidate=${edgeCache.swrSec}`
    : `public, max-age=${edgeCache.ttlSec}`;
}

function getHubStub(env: LiveEnv, project: LiveProjectConfig, hub: string, locationHint = project.shardConfig.locationHint): DurableObjectStub {
  if (!env.LIVE_HUB) {
    throw new LiveError("unavailable", "LIVE_HUB Durable Object binding is not configured.", 503);
  }
  const objectName = projectHubObjectName(project.id, hub);
  const id = env.LIVE_HUB.idFromName(objectName);
  return locationHint ? env.LIVE_HUB.get(id, { locationHint }) : env.LIVE_HUB.get(id);
}

const runtimeContextCache = new WeakMap<LiveProjectConfig, Map<string, ReturnType<typeof buildRuntimeContext>>>();
const serializedContextCache = new WeakMap<LiveProjectConfig, Map<string, string>>();

function cachedRuntimeContext(project: LiveProjectConfig, hub: string): ReturnType<typeof buildRuntimeContext> {
  let byHub = runtimeContextCache.get(project);
  if (!byHub) {
    byHub = new Map();
    runtimeContextCache.set(project, byHub);
  }
  let cached = byHub.get(hub);
  if (cached === undefined) {
    cached = buildRuntimeContext(project, hub);
    byHub.set(hub, cached);
  }
  return cached;
}

function serializedRuntimeContext(project: LiveProjectConfig, hub: string): string {
  let byHub = serializedContextCache.get(project);
  if (!byHub) {
    byHub = new Map();
    serializedContextCache.set(project, byHub);
  }
  let cached = byHub.get(hub);
  if (cached === undefined) {
    cached = JSON.stringify(cachedRuntimeContext(project, hub));
    byHub.set(hub, cached);
  }
  return cached;
}

async function forwardRpc(
  env: LiveEnv,
  project: LiveProjectConfig,
  hub: string,
  method: "GET" | "POST" | "PUT" | "DELETE",
  internalPath: string,
  body?: unknown,
  extraHeaders?: Record<string, string>,
): Promise<Response> {
  const stub = getHubStub(env, project, hub);
  const headers = new Headers();
  headers.set(INTERNAL_CONTEXT_HEADER, serializedRuntimeContext(project, hub));
  if (extraHeaders) {
    for (const [k, v] of Object.entries(extraHeaders)) {
      headers.set(k, v);
    }
  }
  if (body !== undefined) {
    headers.set("content-type", "application/json");
  }
  return stub.fetch(
    new Request(`https://durango-live.internal${internalPath}`, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
    }),
  );
}

async function forwardRawToHub(
  env: LiveEnv,
  project: LiveProjectConfig,
  hub: string,
  method: "GET" | "POST" | "PUT" | "DELETE",
  internalPath: string,
  request: Request,
  extraHeaders?: Record<string, string>,
): Promise<Response> {
  const stub = getHubStub(env, project, hub);
  const headers = new Headers();
  const contentType = request.headers.get("content-type");
  if (contentType) headers.set("content-type", contentType);
  const contentLength = request.headers.get("content-length");
  if (contentLength) headers.set("content-length", contentLength);
  headers.set(INTERNAL_CONTEXT_HEADER, serializedRuntimeContext(project, hub));
  if (extraHeaders) {
    for (const [k, v] of Object.entries(extraHeaders)) {
      headers.set(k, v);
    }
  }
  const hasBody = method === "POST" || method === "PUT";
  return stub.fetch(
    new Request(`https://durango-live.internal${internalPath}`, {
      method,
      headers,
      body: hasBody ? request.body : undefined,
    }),
  );
}

const POST_STATE_ROUTES = new Set([
  "/state/get",
  "/state/set",
  "/state/delete",
  "/state/increment",
  "/state/rate-limit",
  "/state/log/append",
  "/state/log/get",
  "/state/list",
]);

const POST_JOB_ROUTES = new Set(["/jobs/schedule", "/jobs/cancel", "/jobs/get", "/jobs/list"]);

const POST_QUEUE_ROUTES = new Set([
  "/queues/send",
  "/queues/send-batch",
  "/queues/stats",
  "/queues/dlq/list",
  "/queues/dlq/replay",
  "/queues/dlq/replay-all",
  "/queues/dlq/purge",
]);

const POST_WORKFLOW_ROUTES = new Set([
  "/workflows/create",
  "/workflows/get",
  "/workflows/event",
  "/workflows/pause",
  "/workflows/resume",
  "/workflows/terminate",
]);

const POST_DB_SCHEMA_MANIFEST_ROUTES = new Set([
  "/recovery",
  "/schema/apply",
  "/manifest",
  "/db/query",
  "/db/mutate",
  "/db/search",
  "/db/vector-search",
  "/snapshots/create",
  "/snapshots/restore",
  "/cdc/ingest",
  "/reactivity/subscribe",
  "/reactivity/unsubscribe",
  "/obs/run",
]);

const GET_SCHEMA_MANIFEST_ROUTES = new Set([
  "/export",
  "/schema",
  "/schema/history",
  "/snapshots",
  "/manifest",
  "/cdc/status",
  "/reactivity/stats",
  "/obs/logs",
  "/obs/presence",
  "/obs/workflows",
  "/obs/queues",
  "/obs/usage",
]);

const INTERNAL_DASHBOARD_GET_EXACT = new Set([
  "/fn/release",
  "/obs/analytics",
  "/stats",
  "/schema",
  "/schema/history",
  "/manifest",
  "/snapshots",
  "/cdc/status",
  "/reactivity/stats",
  "/jobs",
  "/storage/files",
  "/obs/logs",
  "/obs/presence",
  "/obs/workflows",
  "/obs/queues",
  "/obs/usage",
]);

const INTERNAL_DASHBOARD_POST_EXACT = new Set([
  "/obs/refresh-shadow",
  "/fn/rollback", "/fn/query", "/fn/mutation", "/fn/action", "/jobs/retry",
  "/schema/apply",
  "/manifest",
  "/snapshots/create",
  "/snapshots/restore",
  "/queues/dlq/replay",
  "/queues/dlq/replay-all",
  "/queues/dlq/purge",
  "/jobs/cancel",
  "/jobs/list",
  "/workflows/pause",
  "/workflows/resume",
  "/workflows/terminate",
  "/workflows/event",
  "/db/query",
  "/db/mutate",
  "/db/search",
  "/db/vector-search",
  "/obs/run",
]);

function isAllowedInternalDashboardRoute(method: string, subpath: string): boolean {
  if (method === "GET") {
    if (INTERNAL_DASHBOARD_GET_EXACT.has(subpath)) return true;
    return (
      /^\/queues\/[^/]+\/dlq$/.test(subpath) ||
      /^\/workflows\/[^/]+$/.test(subpath) ||
      /^\/storage\/files\/[^/]+\/metadata$/.test(subpath) ||
      /^\/storage\/files\/[^/]+$/.test(subpath)
    );
  }
  if (method === "POST") {
    if (INTERNAL_DASHBOARD_POST_EXACT.has(subpath)) return true;
    return (
      /^\/snapshots\/[^/]+\/restore$/.test(subpath) ||
      /^\/jobs\/[^/]+\/cancel$/.test(subpath) ||
      /^\/queues\/[^/]+\/dlq\/(?:replay|purge)$/.test(subpath) ||
      /^\/workflows\/[^/]+\/(?:pause|resume|terminate|events)$/.test(subpath) ||
      /^\/storage\/files\/[^/]+\/url$/.test(subpath)
    );
  }
  if (method === "DELETE") {
    return /^\/storage\/files\/[^/]+$/.test(subpath);
  }
  return false;
}

const READ_ONLY_INTERNAL_POST_ROUTES = new Set([
  "/db/query",
  "/db/search",
  "/db/vector-search",
  "/jobs/list",
  "/obs/usage",
  "/obs/queues",
  "/obs/logs",
]);

function explicitHubForRequest(
  url: URL,
  body: Record<string, unknown> | undefined,
  project: LiveProjectConfig,
): string | undefined {
  const explicitHub = url.searchParams.get("hub") ?? (typeof body?.hub === "string" ? body.hub : undefined);
  const explicitShardKey =
    url.searchParams.get("shardKey") ?? (typeof body?.shardKey === "string" ? body.shardKey : undefined);
  if (explicitHub || explicitShardKey) {
    return resolveHubName({
      hub: explicitHub,
      shardKey: explicitShardKey,
      shardConfig: project.shardConfig,
      maxShards: project.limits.maxShards,
    });
  }

  return undefined;
}

function workflowHub(
  id: string,
  url: URL,
  body: Record<string, unknown>,
  project: LiveProjectConfig,
) {
  return explicitHubForRequest(url, body, project) ?? resolveBoundedHubForKey(`wf:${id}`, project.limits.maxShards);
}

function resolveInternalDashboardHub(
  subpath: string,
  url: URL,
  body: Record<string, unknown> | undefined,
  project: LiveProjectConfig,
): string {
  const requested = explicitHubForRequest(url, body, project);
  if (requested) return requested;

  // Match public API bounded shard routing for queue and workflow operations
  const restQueueMatch = /^\/queues\/([^/]+)\/dlq(?:\/(?:replay|purge))?$/.exec(subpath);
  if (restQueueMatch) {
    const queueName = validateQueueName(decodePathParamOrThrow(restQueueMatch[1]!));
    return resolveBoundedHubForKey(`queue:${queueName}`, project.limits.maxShards);
  }
  if (subpath.startsWith("/queues/dlq/")) {
    const rawQueue = url.searchParams.get("queue") ?? (typeof body?.queue === "string" ? body.queue : undefined);
    if (rawQueue && rawQueue.trim()) {
      const queueName = validateQueueName(rawQueue);
      return resolveBoundedHubForKey(`queue:${queueName}`, project.limits.maxShards);
    }
  }

  const restWfMatch = /^\/workflows\/([^/]+)(?:\/(?:pause|resume|terminate|events))?$/.exec(subpath);
  if (restWfMatch && !["pause", "resume", "terminate", "event"].includes(restWfMatch[1]!)) {
    const workflowId = validateWorkflowId(decodePathParamOrThrow(restWfMatch[1]!));
    return resolveBoundedHubForKey(`wf:${workflowId}`, project.limits.maxShards);
  }
  if (
    subpath === "/workflows/pause" ||
    subpath === "/workflows/resume" ||
    subpath === "/workflows/terminate" ||
    subpath === "/workflows/event"
  ) {
    const rawId =
      url.searchParams.get("id") ??
      url.searchParams.get("workflowId") ??
      (typeof body?.id === "string" ? body.id : undefined) ??
      (typeof body?.workflowId === "string" ? body.workflowId : undefined);
    if (rawId && rawId.trim()) {
      const workflowId = validateWorkflowId(rawId);
      return resolveBoundedHubForKey(`wf:${workflowId}`, project.limits.maxShards);
    }
  }

  return resolveHubName({
    hub: undefined,
    shardKey: undefined,
    shardConfig: project.shardConfig,
    maxShards: project.limits.maxShards,
  });
}

function isMutatingInternalProxyRequest(method: string, subpath: string): boolean {
  if (method === "GET" || method === "HEAD" || method === "OPTIONS") return false;
  if (method === "POST" && READ_ONLY_INTERNAL_POST_ROUTES.has(subpath)) return false;
  return true;
}

function getControlPlaneSecret(env: LiveEnv): string | undefined {
  return env.DURANGO_LIVE_CONTROL_SECRET?.trim() || env.DURANGO_CONTROL_PLANE_SECRET?.trim() || undefined;
}

const DEFAULT_CONSOLE_ALLOWED_ORIGINS = [
  "https://andromedus.dev",
  "https://www.andromedus.dev",
  "https://durango.sh",
];

function isLoopbackHost(hostname: string): boolean {
  const h = hostname.trim().toLowerCase();
  return h === "localhost" || h === "127.0.0.1" || h === "::1" || h === "[::1]";
}

function isAllowedConsoleOrigin(origin: string | null, requestUrl: URL, env: LiveEnv): boolean {
  if (!origin) return true;
  let parsed: URL;
  try {
    parsed = new URL(origin);
  } catch {
    return false;
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    return false;
  }

  const allowed = [...DEFAULT_CONSOLE_ALLOWED_ORIGINS];
  const configured = [env.LIVE_CONSOLE_ORIGIN, env.LIVE_CONSOLE_ORIGINS]
    .filter((v): v is string => typeof v === "string" && v.trim().length > 0)
    .flatMap((v) => v.split(",").map((part) => part.trim()).filter(Boolean));
  for (const entry of configured) {
    allowed.push(entry);
  }
  if (env.DURANGO_CONTROL_PLANE_URL) {
    try {
      const cpUrl = new URL(env.DURANGO_CONTROL_PLANE_URL);
      if (cpUrl.protocol === "http:" || cpUrl.protocol === "https:") {
        allowed.push(cpUrl.origin);
      }
    } catch {
      // Ignore invalid control plane URL
    }
  }

  if (isOriginAllowed(origin, allowed)) {
    return true;
  }

  if (isLoopbackHost(parsed.hostname)) {
    const isDevRuntime =
      isLoopbackHost(requestUrl.hostname) ||
      !env.LIVE_DOMAIN?.trim() ||
      isLoopbackHost(env.LIVE_DOMAIN);
    if (isDevRuntime) return true;
    if (env.DURANGO_CONTROL_PLANE_URL) {
      try {
        if (isLoopbackHost(new URL(env.DURANGO_CONTROL_PLANE_URL).hostname)) {
          return true;
        }
      } catch {
        // Ignore invalid URL
      }
    }
  }

  return false;
}

function extractConsoleWsCredentials(request: Request): {
  token: string | null;
  offeredV1Subprotocol: boolean;
} {
  let token: string | null = null;
  let offeredV1Subprotocol = false;

  const protoHeader = request.headers.get("sec-websocket-protocol");
  if (protoHeader) {
    const protocols = protoHeader
      .split(",")
      .map((p) => p.trim())
      .filter(Boolean);
    for (const proto of protocols) {
      if (proto === WS_SUBPROTOCOL_V1) {
        offeredV1Subprotocol = true;
      } else if (proto.startsWith(WS_SUBPROTOCOL_AUTH_PREFIX)) {
        const value = proto.slice(WS_SUBPROTOCOL_AUTH_PREFIX.length).trim();
        if (value && !token) token = value;
      }
    }
  }

  if (!token) {
    token = extractBearerToken(request);
  }

  return { token, offeredV1Subprotocol };
}

async function handleInternalConsoleWs(
  request: Request,
  url: URL,
  slug: string,
  env: LiveEnv,
  deps: { fetchImpl: typeof fetch; now: () => number },
): Promise<Response> {
  const secret = getControlPlaneSecret(env);
  if (!secret) {
    return jsonWithCors(
      { error: "unavailable", message: "Control plane secret is not configured." },
      503,
    );
  }

  if (!SLUG_RE.test(slug)) {
    return jsonWithCors({ error: "not_found", message: "Route not found." }, 404);
  }

  const origin = request.headers.get("origin");
  if (origin && !isAllowedConsoleOrigin(origin, url, env)) {
    return jsonWithCors({ error: "forbidden", message: "Console origin not allowed." }, 403);
  }

  if (request.headers.get("upgrade")?.toLowerCase() !== "websocket") {
    return jsonWithCors(
      { error: "upgrade_required", message: "Connect to /ws with a WebSocket upgrade." },
      426,
      undefined,
      { upgrade: "websocket" },
    );
  }

  const { token, offeredV1Subprotocol } = extractConsoleWsCredentials(request);
  if (!token) {
    return jsonWithCors(
      { error: "unauthorized", message: "Missing console observer authentication token." },
      401,
    );
  }

  let verified: Awaited<ReturnType<typeof verifyConsoleObsJwt>>;
  try {
    verified = await verifyConsoleObsJwt(token, secret, slug, {
      nowSec: Math.floor(deps.now() / 1000),
    });
  } catch (err) {
    if (err instanceof LiveError) {
      return jsonWithCors({ error: err.code, message: err.message }, err.status);
    }
    return jsonWithCors({ error: "unauthorized", message: "Invalid console observer token." }, 401);
  }

  let project: LiveProjectConfig | null;
  try {
    project = await getProjectConfig(slug, env, deps);
  } catch (err) {
    if (err instanceof LiveError) {
      return jsonWithCors({ error: err.code, message: err.message }, err.status);
    }
    return jsonWithCors({ error: "unavailable", message: "Failed to load project configuration." }, 503);
  }
  if (!project) {
    return jsonWithCors({ error: "not_found", message: `Project ${JSON.stringify(slug)} not found.` }, 404);
  }
  if (verified.projectId !== project.id) {
    return jsonWithCors(
      { error: "forbidden", message: "Console observer token projectId does not match project." },
      403,
    );
  }

  let resolvedHub: string;
  try {
    const requestedHub = url.searchParams.get("hub");
    const requestedShardKey = url.searchParams.get("shardKey");
    resolvedHub = resolveHubName({
      hub: requestedHub ?? (requestedShardKey ? undefined : verified.hub),
      shardKey: requestedShardKey,
      shardConfig: project.shardConfig,
      maxShards: project.limits.maxShards,
    });
  } catch (err) {
    if (err instanceof LiveError) {
      return jsonWithCors({ error: err.code, message: err.message }, err.status);
    }
    return jsonWithCors({ error: "invalid", message: "Invalid hub or shard parameters." }, 400);
  }

  const forwardHeaders = new Headers(request.headers);
  for (const key of [...forwardHeaders.keys()]) {
    if (key.toLowerCase().startsWith("x-durango-live-")) {
      forwardHeaders.delete(key);
    }
  }
  forwardHeaders.set(INTERNAL_CONTEXT_HEADER, JSON.stringify(buildRuntimeContext(project, resolvedHub)));
  forwardHeaders.set("x-durango-live-console-read", "1");
  forwardHeaders.set(INTERNAL_CONSOLE_OBSERVER_HEADER, "1");
  const serializedUser = JSON.stringify({
    user: { id: verified.sub },
    expiresAt: verified.expiresAt,
  }).replace(/[^\x20-\x7e]/g, (ch) => "\\u" + ch.charCodeAt(0).toString(16).padStart(4, "0"));
  forwardHeaders.set(INTERNAL_USER_HEADER, serializedUser);
  if (offeredV1Subprotocol) {
    forwardHeaders.set(INTERNAL_SUBPROTOCOL_HEADER, WS_SUBPROTOCOL_V1);
  }

  try {
    const stub = getHubStub(env, project, resolvedHub);
    const forwardUrl = new URL("https://durango-live.internal/__live/ws");
    forwardUrl.search = url.search;
    return await stub.fetch(new Request(forwardUrl.toString(), { method: "GET", headers: forwardHeaders }));
  } catch (err) {
    if (err instanceof LiveError) {
      return jsonWithCors({ error: err.code, message: err.message }, err.status);
    }
    return jsonWithCors({ error: "unavailable", message: "Failed to route console WebSocket to hub." }, 503);
  }
}

async function handleInternalProjectProxy(
  request: Request,
  url: URL,
  slug: string,
  subpath: string,
  env: LiveEnv,
  deps: { fetchImpl: typeof fetch; now: () => number },
): Promise<Response> {
  const secret = getControlPlaneSecret(env);
  if (!secret) {
    return jsonWithCors(
      { error: "unavailable", message: "Control plane secret is not configured." },
      503,
    );
  }
  const provided = request.headers.get("x-control-plane-secret")?.trim() || extractBearerToken(request);
  if (!provided || !timingSafeEqualStrings(provided, secret)) {
    return jsonWithCors({ error: "unauthorized", message: "Invalid control plane secret." }, 401);
  }

  if (!SLUG_RE.test(slug)) {
    return jsonWithCors({ error: "not_found", message: "Route not found." }, 404);
  }
  if (!isAllowedInternalDashboardRoute(request.method, subpath)) {
    return jsonWithCors({ error: "not_found", message: "Unknown internal dashboard route." }, 404);
  }

  let project: LiveProjectConfig | null;
  try {
    project = await getProjectConfig(slug, env, subpath === "/obs/refresh-shadow" ? { ...deps, bypassCache: true } : deps);
  } catch (err) {
    if (err instanceof LiveError) {
      return jsonWithCors({ error: err.code, message: err.message }, err.status);
    }
    return jsonWithCors({ error: "unavailable", message: "Failed to load project configuration." }, 503);
  }
  if (!project) {
    return jsonWithCors({ error: "not_found", message: `Project ${JSON.stringify(slug)} not found.` }, 404);
  }
  if (project.status === "suspended" && isMutatingInternalProxyRequest(request.method, subpath)) {
    return jsonWithCors(
      { error: "project_suspended", message: `Project ${JSON.stringify(project.slug)} is suspended.` },
      403,
    );
  }

  if (subpath.startsWith("/fn/") && request.method === "POST") {
    if (functionsDisabled(env) || previewsDisabled(env, project))
      return jsonWithCors({ error: "unavailable", message: "Hosted execution disabled." }, 503);
    const limited = enforceProjectRateLimit(project, Date.now(), new Headers());
    if (limited) return limited;
  }
  const secretHeaders = {
    [INTERNAL_SECRET_AUTHED_HEADER]: "1",
    ...(!isMutatingInternalProxyRequest(request.method, subpath) && { "x-durango-live-console-read": "1" }),
  };

  try {
    if (request.method === "GET" && /^\/storage\/files\/[^/]+$/.test(subpath)) {
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      return await forwardRawToHub(env, project, hub, "GET", `/__live${subpath}${url.search}`, request, secretHeaders);
    }

    if (request.method === "POST") {
      const body = await readOptionalJsonObject(request);
      const explicitHub = url.searchParams.get("hub") ?? (typeof body.hub === "string" ? body.hub : undefined);
      const explicitShardKey =
        url.searchParams.get("shardKey") ?? (typeof body.shardKey === "string" ? body.shardKey : undefined);
      const hub = resolveInternalDashboardHub(subpath, url, body, project);
      if (subpath === "/obs/refresh-shadow") {
        if (project.isAnonymous || project.account?.mode !== "shadow")
          throw new LiveError("forbidden", "Shadow metering required.");
        if (body.hosting === true) return await refreshHostedShadow(env, project);
        return await forwardRpc(env, project, hub, "POST", "/__live/obs/refresh-shadow", undefined, secretHeaders);
      }
      if (["/fn/query", "/fn/mutation", "/fn/action"].includes(subpath)) {
        if (hub !== "global") {
          await ensureShardSynced(env, project, hub, deps.now());
        }
        const isMutationOrAction = subpath !== "/fn/query";
        if (isMutationOrAction) {
          invalidateEdgeCacheForHub(project.id, hub);
          await flushEdgeHitsForHub(env, project.id, hub, false);
        }
        try {
          return await forwardRpc(env, project, hub, "POST", "/__live" + subpath, {
            call: { path: body.path, args: body.args, expectedVersion: body.expectedVersion },
            user: null,
            server: false,
            baseUrl: url.origin + "/v1/projects/" + encodeURIComponent(project.slug),
          });
        } finally {
          if (isMutationOrAction) {
            invalidateEdgeCacheForHub(project.id, hub);
          }
        }
      }
      if (subpath === "/fn/rollback") {
        invalidateEdgeCacheForProject(project.id);
        await flushEdgeHitsForProject(env, project.id, false);
        const res = await forwardRpc(env, project, "global", "POST", "/__live/fn/rollback", body, secretHeaders);
        if (res.ok) {
          const out = (await res.clone().json().catch(() => null)) as { release?: string } | null;
          onProjectDeploymentChanged(project.id, out?.release ?? null, deps.now());
        } else {
          invalidateEdgeCacheForProject(project.id);
        }
        return res;
      }
      const mutatesAppDb =
        subpath === "/db/mutate" ||
        subpath === "/schema/apply" ||
        subpath === "/snapshots/restore" ||
        /^\/snapshots\/[^/]+\/restore$/.test(subpath);
      if (mutatesAppDb) {
        invalidateEdgeCacheForHub(project.id, hub);
        await flushEdgeHitsForHub(env, project.id, hub, false);
      }
      const payload =
        /^\/storage\/files\/[^/]+\/url$/.test(subpath) && typeof body.baseUrl !== "string"
          ? { ...body, baseUrl: `${url.origin}/v1/projects/${encodeURIComponent(project.slug)}` }
          : body;
      const res = await forwardRpc(env, project, hub, "POST", `/__live${subpath}${url.search}`, payload, secretHeaders);
      if (mutatesAppDb) {
        invalidateEdgeCacheForHub(project.id, hub);
      }
      if (!explicitHub && !explicitShardKey && hub !== "global") {
        if (res.status === 404) {
          return await forwardRpc(env, project, "global", "POST", `/__live${subpath}${url.search}`, payload, secretHeaders);
        }
        if (res.status === 200 && subpath.includes("/dlq/")) {
          const clone = await res.clone().json().catch(() => null) as { ok?: boolean; replayed?: number; purged?: number } | null;
          if (clone && (clone.ok === false || (clone.replayed === 0 && clone.purged === undefined) || clone.purged === 0)) {
            return await forwardRpc(env, project, "global", "POST", `/__live${subpath}${url.search}`, payload, secretHeaders);
          }
        }
      }
      return res;
    }

    const explicitHub = url.searchParams.get("hub");
    const explicitShardKey = url.searchParams.get("shardKey");
    const hub = resolveInternalDashboardHub(subpath, url, undefined, project);
    const method = request.method as "GET" | "DELETE";
    const res = await forwardRpc(env, project, hub, method, `/__live${subpath}${url.search}`, undefined, secretHeaders);
    if (!explicitHub && !explicitShardKey && hub !== "global" && res.status === 404) {
      return await forwardRpc(env, project, "global", method, `/__live${subpath}${url.search}`, undefined, secretHeaders);
    }
    return res;
  } catch (err) {
    if (err instanceof LiveError) {
      return jsonWithCors({ error: err.code, message: err.message, ...(err.details ?? {}) }, err.status);
    }
    const message = err instanceof Error ? err.message : "Internal Durango Live error.";
    return jsonWithCors({ error: "invalid", message }, 400);
  }
}

// Invalidation reaches only the receiving isolate. Bound cache repairs
// independently of normal traffic, including across projects from one IP.
function allowKeyRefresh(project: string, client: string, now: number) {
  for (const [key, maximum] of [[`project:${project}`, 12], [`client:${client}`, 24]] as const) {
    const window = keyRefreshWindows.get(key);
    if (!window || now - window.windowStart >= RATE_LIMIT_WINDOW_MS) {
      evictRateWindowMap(keyRefreshWindows, key, now);
      keyRefreshWindows.set(key, { windowStart: now, count: 1 });
    } else if (window.count >= maximum) return false;
    else window.count++;
  }
  return true;
}

export async function handleWorkerFetch(
  request: Request,
  env: LiveEnv,
  deps?: WorkerDeps,
  ctx?: ExecutionContext,
): Promise<Response> {
  return routeRequest(request, env, deps, ctx);
}

async function routeRequest(
  request: Request,
  env: LiveEnv,
  deps?: WorkerDeps,
  ctx?: ExecutionContext,
  refreshed?: LiveProjectConfig,
): Promise<Response> {
  const url = new URL(request.url);
  const now = deps?.now ?? (() => Date.now());
  const fetchImpl = deps?.fetchImpl ?? fetch;

  // 1. Health checks. /healthz only shows that the Worker runs. /readyz also
  // does a project lookup, which every hosted project request depends on.
  if (url.pathname === "/healthz" && request.method === "GET") {
    return jsonWithCors({ ok: true, service: "durango-live", ts: now() }, 200);
  }
  if (url.pathname === "/readyz" && request.method === "GET") {
    const problem = await probeControlPlane(env, { fetchImpl, now });
    return problem
      ? jsonWithCors({ ok: false, error: "unavailable", message: problem }, 503)
      : jsonWithCors({ ok: true, service: "durango-live", ts: now() }, 200);
  }

  if (url.pathname === "/v1/internal/usage" && request.method === "POST") {
    const secret = getControlPlaneSecret(env);
    if (!secret || !timingSafeEqualStrings(extractBearerToken(request) ?? "", secret))
      return jsonWithCors({ error: "unauthorized" }, 401);
    try {
      const { account, op } = await readOptionalJsonObject(request) as unknown as MeterRequest;
      if (!account?.owner || !["free", "payg", "pro", "scale"].includes(account.tier) ||
          !["shadow", "enforce", "prepaid"].includes(account.mode) ||
          !["summary", "project", "projects", "history", "restore", "limit", "credit", "admit", "purge", "setup", "enable", "disable", "authorize", "reverse"].includes(op?.kind))
        throw new LiveError("invalid", "Invalid account operation.");
      await flushEdgeHitsForOwner(env, account.owner, true);
      const result = await meter(env, account, op, op.kind === "admit" && op.project ? op.project + ":mail" : undefined);
      return Response.json(result ?? { ok: true }, { headers: { "cache-control": "no-store" } });
    } catch (err) {
      if (err instanceof LiveError) return jsonWithCors({ error: err.code, message: err.message }, err.status);
      return jsonWithCors({ error: "unavailable" }, 503);
    }
  }

  // 2. Internal config cache invalidation
  if (url.pathname === "/v1/internal/cache/invalidate" && request.method === "POST") {
    const secret = getControlPlaneSecret(env);
    if (!secret) {
      return jsonWithCors(
        { error: "unavailable", message: "Control plane secret is not configured." },
        503,
      );
    }
    const provided = request.headers.get("x-control-plane-secret")?.trim() || extractBearerToken(request);
    if (!provided || !timingSafeEqualStrings(provided, secret)) {
      return jsonWithCors({ error: "unauthorized", message: "Invalid control plane secret." }, 401);
    }
    let slug: string | undefined;
    try {
      const body = await readOptionalJsonObject(request);
      if (typeof body.slug === "string" && body.slug.trim()) {
        slug = body.slug.trim().toLowerCase();
      }
    } catch (err) {
      const message = err instanceof Error ? err.message : "Invalid JSON body.";
      return jsonWithCors({ error: "invalid", message }, 400);
    }
    if (slug) {
      const cached = getCachedProjectConfig(slug, now());
      if (cached) {
        onProjectDeploymentChanged(cached.id, null, now());
      }
    } else {
      edgeQueryCache.clear();
      projectGlobalRelease.clear();
      projectGlobalDeployment.clear();
      syncedShardRelease.clear();
    }
    invalidateProjectConfig(slug);
    return jsonWithCors({ ok: true, invalidated: slug ?? "*" }, 200);
  }

  // 2a. Internal project storage purge (works even after Postgres soft-delete)
  if (url.pathname === "/v1/internal/projects/purge" && request.method === "POST") {
    const secret = getControlPlaneSecret(env);
    if (!secret) {
      return jsonWithCors(
        { error: "unavailable", message: "Control plane secret is not configured." },
        503,
      );
    }
    const provided = request.headers.get("x-control-plane-secret")?.trim() || extractBearerToken(request);
    if (!provided || !timingSafeEqualStrings(provided, secret)) {
      return jsonWithCors({ error: "unauthorized", message: "Invalid control plane secret." }, 401);
    }
    try {
      const body = await readOptionalJsonObject(request);
      const projectId = validateProjectId(typeof body.projectId === "string" ? body.projectId.trim() : "");
      const slug = typeof body.slug === "string" && body.slug.trim() ? body.slug.trim().toLowerCase() : undefined;
      const maxShards =
        typeof body.maxShards === "number" && Number.isFinite(body.maxShards) && body.maxShards >= 1
          ? Math.min(512, Math.floor(body.maxShards))
          : 1;
      if (slug) {
        invalidateProjectConfig(slug);
      }
      onProjectDeploymentChanged(projectId, null);
      if (!env.LIVE_HUB) {
        throw new LiveError("unavailable", "LIVE_HUB Durable Object binding is not configured.", 503);
      }
      const hubs = listPossibleProjectHubs(maxShards);
      await revokeHosting(env, projectId, "purge");
      let purgedHubs = 0;
      let emptyHubs = 0;
      let closedSockets = 0;
      let deletedR2Objects = 0;
      for (let i = 0; i < hubs.length; i += FANOUT_BATCH_SIZE) {
        const batch = hubs.slice(i, i + FANOUT_BATCH_SIZE);
        const settled = await Promise.allSettled(
          batch.map(async (hub) => {
            const objectName = projectHubObjectName(projectId, hub);
            const stub = env.LIVE_HUB.get(env.LIVE_HUB.idFromName(objectName));
            const res = await stub.fetch(
              new Request("https://durango-live.internal/__live/purge", {
                method: "POST",
              }),
            );
            if (!res.ok) return null;
            const payload = (await res.json().catch(() => ({}))) as {
              empty?: boolean;
              closedSockets?: number;
              deletedR2Objects?: number;
            };
            return {
              closedSockets: Number(payload.closedSockets ?? 0) || 0,
              empty: payload.empty === true,
              deletedR2Objects: Number(payload.deletedR2Objects ?? 0) || 0,
            };
          }),
        );
        for (const outcome of settled) {
          if (outcome.status === "fulfilled" && outcome.value) {
            purgedHubs += 1;
            if (outcome.value.empty) emptyHubs += 1;
            closedSockets += outcome.value.closedSockets;
            deletedR2Objects += outcome.value.deletedR2Objects;
          }
        }
      }
      closedSockets += await closeScopedHubs(env, projectId);
      closedSockets += await closeDocHubs(env, projectId);
      return jsonWithCors(
        { ok: true, projectId, slug: slug ?? null, purgedHubs, emptyHubs, totalHubs: hubs.length, closedSockets, deletedR2Objects },
        200,
      );
    } catch (err) {
      if (err instanceof LiveError) {
        return jsonWithCors({ error: err.code, message: err.message }, err.status);
      }
      const message = err instanceof Error ? err.message : "Failed to purge project storage.";
      return jsonWithCors({ error: "invalid", message }, 400);
    }
  }

  // 2a-bis. Internal project WebSocket disconnect (used on project suspension)
  const retirePreview = url.pathname === "/v1/internal/projects/retire-preview";
  if ((retirePreview || url.pathname === "/v1/internal/projects/disconnect") && request.method === "POST") {
    const secret = getControlPlaneSecret(env);
    if (!secret) {
      return jsonWithCors(
        { error: "unavailable", message: "Control plane secret is not configured." },
        503,
      );
    }
    const provided = request.headers.get("x-control-plane-secret")?.trim() || extractBearerToken(request);
    if (!provided || !timingSafeEqualStrings(provided, secret)) {
      return jsonWithCors({ error: "unauthorized", message: "Invalid control plane secret." }, 401);
    }
    try {
      const body = await readOptionalJsonObject(request);
      const projectId = validateProjectId(typeof body.projectId === "string" ? body.projectId.trim() : "");
      if (retirePreview) {
        // Never call back into control here. A project transition may be
        // waiting for this acknowledgement before it can commit.
        invalidateEdgeCacheForHub(projectId, "global");
        const ns = env.LIVE_HUB;
        const hub = ns.get(ns.idFromName(projectHubObjectName(projectId, "global"))) as DurableObjectStub & {
          retirePreviewRpc(): Promise<boolean>;
        };
        const retired = await hub.retirePreviewRpc();
        invalidateEdgeCacheForHub(projectId, "global");
        return jsonWithCors({ retired, projectId }, retired === true ? 200 : 503);
      }
      const slug = typeof body.slug === "string" && body.slug.trim() ? body.slug.trim().toLowerCase() : undefined;
      const maxShards =
        typeof body.maxShards === "number" && Number.isFinite(body.maxShards) && body.maxShards >= 1
          ? Math.min(512, Math.floor(body.maxShards))
          : 1;
      const reason = typeof body.reason === "string" && body.reason.trim() ? body.reason.trim() : "Project suspended";
      if (slug) invalidateProjectConfig(slug);
      onProjectDeploymentChanged(projectId, null, now());
      // Fence requests already authorized from another isolate's positive cache.
      // A control lookup failure must not prevent the socket disconnect itself.
      const latest = slug ? await getProjectConfig(slug, env, { fetchImpl, now, bypassCache: true }).catch(() => null) : null;
      const current = latest?.id === projectId ? latest : null;
      const suspend = body.suspend === true && (!current?.configVersion || current.status === "suspended");
      const claim = body.claim === true;
      const hostingOk = claim
        ? current?.isAnonymous === false && await revokeHosting(env, projectId, "claim").then(() => true, () => false)
        : !suspend || await revokeHosting(env, projectId, "suspend").then(() => true, () => false);
      let disconnectedHubs = 0;
      if (!env.LIVE_HUB) {
        throw new LiveError("unavailable", "LIVE_HUB Durable Object binding is not configured.", 503);
      }
      const hubs = listPossibleProjectHubs(maxShards);
      let closedSockets = 0;
      for (let i = 0; i < hubs.length; i += FANOUT_BATCH_SIZE) {
        const batch = hubs.slice(i, i + FANOUT_BATCH_SIZE);
        const settled = await Promise.allSettled(
          batch.map(async (hub) => {
            const objectName = projectHubObjectName(projectId, hub);
            const stub = env.LIVE_HUB.get(env.LIVE_HUB.idFromName(objectName));
            const res = await stub.fetch(
              new Request("https://durango-live.internal/__live/disconnect", {
                method: "POST",
                headers: {
                  "content-type": "application/json",
                  ...(current ? { [INTERNAL_CONTEXT_HEADER]: JSON.stringify(buildRuntimeContext(current, hub)) } : {}),
                },
                body: JSON.stringify({ reason, suspend }),
              }),
            );
            if (!res.ok) throw new Error("Hub disconnect failed");
            const payload = await res.json() as { ok?: boolean; closedSockets?: number };
            if (payload.ok !== true || typeof payload.closedSockets !== "number" ||
                !Number.isSafeInteger(payload.closedSockets) || payload.closedSockets < 0) {
              throw new Error("Invalid hub acknowledgment");
            }
            return payload.closedSockets;
          }),
        );
        for (const outcome of settled) {
          if (outcome.status === "fulfilled") {
            disconnectedHubs++;
            closedSockets += outcome.value;
          }
        }
      }
      closedSockets += await closeScopedHubs(env, projectId, { reason, suspend, current });
      closedSockets += await closeDocHubs(env, projectId, { reason, suspend, current });
      const ok = hostingOk && disconnectedHubs === hubs.length && (!slug || !!current);
      return jsonWithCors({ ok, projectId, slug: slug ?? null, closedSockets, totalHubs: hubs.length, disconnectedHubs }, ok ? 200 : 503);
    } catch (err) {
      if (err instanceof LiveError) {
        return jsonWithCors({ error: err.code, message: err.message }, err.status);
      }
      const message = err instanceof Error ? err.message : "Failed to disconnect project sockets.";
      return jsonWithCors({ error: "invalid", message }, 400);
    }
  }

  // 2b. Control-Plane Internal Project Proxy (/v1/internal/projects/:slug/<subpath>)
  const internalProjectMatch = /^\/v1\/internal\/projects\/([^/]+)(\/.*)?$/.exec(url.pathname);
  if (internalProjectMatch) {
    const decodedSlug = safeDecodeUriComponent(internalProjectMatch[1]!);
    if (decodedSlug === null) {
      return jsonWithCors({ error: "not_found", message: "Route not found." }, 404);
    }
    const slug = decodedSlug.trim().toLowerCase();
    const subpath = internalProjectMatch[2] && internalProjectMatch[2].length > 0 ? internalProjectMatch[2] : "/";
    if (
      subpath === "/ws" &&
      request.method === "GET" &&
      request.headers.get("upgrade")?.toLowerCase() === "websocket"
    ) {
      return handleInternalConsoleWs(request, url, slug, env, { fetchImpl, now });
    }
    return handleInternalProjectProxy(request, url, slug, subpath, env, { fetchImpl, now });
  }

  // 3. Project route parsing (path-routed OR subdomain-routed)
  // Opt-in SDK base URL. Only realtime routes can reach the isolated binding.
  const scoped = url.pathname.startsWith("/scoped/v1/projects/");
  const target = scoped ? new URL(url) : url;
  if (scoped) target.pathname = target.pathname.slice("/scoped".length);
  const route = parseProjectRoute(target, env.LIVE_DOMAIN);
  if (scoped && (!route || !["/ws", "/tokens", "/scope", "/publish", "/publish/batch", "/invalidate"].includes(route.subpath))) {
    return jsonWithCors({ error: "not_found" }, 404);
  }
  if (!route) {
    return jsonWithCors({ error: "not_found", message: "Route not found." }, 404);
  }

  let cachedClientIp: string | undefined;
  const getClientIp = () => (cachedClientIp ??= extractEdgeClientIp(request));
  const nowMs = now();
  // Check positive config cache BEFORE unknown-slug rate limit so shared-NAT/IPv6-subnet scans never block known cached projects
  let project: LiveProjectConfig | null = refreshed ?? getCachedProjectConfig(route.slug, nowMs);
  const previewCall = request.method === "POST" &&
    ["/fn/query", "/fn/compute", "/fn/action", "/fn/mutation"].includes(route.subpath) &&
    !request.headers.has("x-andromedus-preview");
  const previewSocket = request.method === "GET" && route.subpath === "/ws";
  const timing = previewCall && url.searchParams.get("timing") === "1" ? new PreviewTiming(nowMs, now) : undefined;
  let source: PreviewSource = "memory";
  let cachedSandbox = project?.isAnonymous === true;
  const canRestore = !project && !scoped && (previewCall || previewSocket) && route.slug.startsWith("dev-");
  if (canRestore) {
    const candidate = cachedPreviewRoute(route.slug, nowMs);
    if (candidate && localPreview(candidate)) project = candidate;
    cachedSandbox = project?.isAnonymous === true;
  }
  if (!project) {
    const unknownCheck = checkUnknownSlugRateLimit(getClientIp(), nowMs);
    if (!unknownCheck.allowed) {
      return jsonWithCors(
        {
          error: "limit_exceeded",
          message: "Too many requests for unknown projects. Retry shortly.",
        },
        429,
        undefined,
        { "retry-after": String(unknownCheck.retryAfterSeconds) },
      );
    }

    try {
      if (canRestore && mayRestorePreview(route.slug, env, nowMs)) {
        const restored = await regionalPreview(env, route.slug, now);
        if (restored && localPreview(restored)) {
          project = restored;
          source = "regional";
          cachedSandbox = true;
          rememberPreviewRoute(project, nowMs);
        }
      }
      if (!project) {
        source = "control";
        project = await getProjectConfig(route.slug, env, { fetchImpl, now });
      }
    } catch (err) {
      if (err instanceof LiveError) {
        return jsonWithCors({ error: err.code, message: err.message }, err.status);
      }
      return jsonWithCors({ error: "unavailable", message: "Failed to load project configuration." }, 503);
    }
  }

  timing?.configDone();
  if (!project) {
    recordUnknownSlugMiss(getClientIp(), now());
    return jsonWithCors({ error: "not_found", message: `Project ${JSON.stringify(route.slug)} not found.` }, 404);
  }

  const origin = request.headers.get("origin");
  const allowedOrigins = origin && env.LIVE_HOSTING && await isHostedOrigin(project.id, origin, project.hostedLabel)
    ? [origin] : project.allowedOrigins;
  const corsHeaders = buildCorsHeaders(origin, allowedOrigins);

  if (project.status !== "active") {
    return jsonWithCors(
      { error: "project_suspended", message: `Project ${JSON.stringify(project.slug)} is suspended.` },
      403,
      corsHeaders,
    );
  }

  if (project.expiresAt) {
    const expiresAtMs = Date.parse(project.expiresAt);
    if (Number.isFinite(expiresAtMs) && expiresAtMs <= now()) {
      return jsonWithCors(
        {
          error: "project_expired",
          message: !project.isAnonymous ? "This project has expired." : `Anonymous sandbox ${JSON.stringify(project.slug)} has expired. Run \`bunx andromedus dev --cloud --new\` for a fresh sandbox or claim a permanent project at https://andromedus.dev.`,
        },
        410,
        corsHeaders,
      );
    }
  }

  // Keep deletion, revocation and diagnostics available during an incident.
  const httpRoute = route.subpath.startsWith("/http/");
  const runsCode =
    httpRoute ||
    (request.method === "POST" &&
      ["/hosting/activate", "/hosting/revert", "/fn/deploy", "/fn/rollback", "/fn/query", "/fn/mutation", "/fn/action", "/fn/compute"].includes(route.subpath));
  if ((runsCode && functionsDisabled(env)) || (previewsDisabled(env, project) &&
      (runsCode || (route.subpath.startsWith("/hosting/") && route.subpath !== "/hosting/delete")))) {
    return jsonWithCors({ error: "unavailable", message: "Hosting or execution temporarily disabled." }, 503, corsHeaders);
  }

  // CORS preflight
  if (request.method === "OPTIONS") {
    if (!isOriginAllowed(origin, allowedOrigins)) {
      return jsonWithCors({ error: "forbidden", message: "Origin not allowed." }, 403);
    }
    return new Response(null, { status: 204, headers: corsHeaders });
  }

  // Enforce Origin allowlist for browser requests (native clients without Origin pass)
  if (origin && !isOriginAllowed(origin, allowedOrigins)) {
    return jsonWithCors({ error: "forbidden", message: "Origin not allowed." }, 403);
  }

  // Only retry before reading the body or dispatching any work. Re-enter
  // routing with the full fresh policy so origin, expiry, roles and status
  // are checked together. Never retry with another tenant or a preview.
  const initialEnv = env;
  const cached = project;
  const repairKeyMiss = async (): Promise<Response | undefined> => {
    if (refreshed || source !== "memory" || cached.isAnonymous ||
        !initialEnv.DURANGO_CONTROL_PLANE_URL || !allowKeyRefresh(cached.id, getClientIp(), now())) return;
    let current: LiveProjectConfig | null;
    try {
      current = await getProjectConfig(cached.slug, initialEnv, { fetchImpl, now, bypassCache: true });
    } catch {
      return jsonWithCors({ error: "unavailable", message: "Unable to refresh project keys." }, 503, corsHeaders);
    }
    if (!current || current.id !== cached.id || current.slug !== cached.slug || current.isAnonymous)
      return jsonWithCors({ error: "unauthorized", message: "Invalid project credentials." }, 401, corsHeaders);
    return routeRequest(request, initialEnv, deps, ctx, current);
  };

  if (scoped) {
    if (!env.LIVE_SCOPED_HUB) return jsonWithCors({ error: "unavailable" }, 503, corsHeaders);
    if (project.isAnonymous) return jsonWithCors({ error: "forbidden", message: "Claim the project first." }, 403, corsHeaders);
    if (["hub", "shardKey", "topic"].some(key => url.searchParams.has(key)))
      return jsonWithCors({ error: "invalid", message: "Scoped routing uses signed tenant topics." }, 400, corsHeaders);
    // Keep all existing project auth, origin, payload, plan and rate checks.
    // The hub name also separates accounting sources from regular sockets.
    env = { ...env, LIVE_HUB: env.LIVE_SCOPED_HUB };
  }

  const local = localPreview(project);
  // Anonymous signing keys are rotated at ownership transfer. Only a locally
  // valid credential can trigger this extra lookup, never ordinary public reads.
  const verifySandboxSigner = async (previous: LiveProjectConfig) => {
    if (!cachedSandbox) return;
    const current = await getProjectConfig(route.slug, env, { fetchImpl, now, bypassCache: true });
    if (!current?.isAnonymous || current.id !== previous.id || current.status !== "active" ||
        current.signingSecret !== previous.signingSecret || !(Date.parse(current.expiresAt ?? "") > now())) {
      throw new LiveError("unauthorized", "Preview credentials expired.");
    }
  };

  // 4. WebSocket connection endpoint
  if ((route.subpath === "/ws" || route.subpath === "/docs/ws") && request.method === "GET") {
    if (request.headers.get("upgrade")?.toLowerCase() !== "websocket") {
      return jsonWithCors(
        { error: "upgrade_required", message: "Connect to /ws with a WebSocket upgrade." },
        426,
        corsHeaders,
        { upgrade: "websocket" },
      );
    }

    const { publishableKey, token, offeredV1Subprotocol } = extractWsCredentials(request, url);
    const document = route.subpath === "/docs/ws";
    const deny = (error: string, message: string, status = 401) => document
      ? refuseSocket(DOC_CLOSE.unauthorized, message, status, offeredV1Subprotocol ? WS_SUBPROTOCOL_V1 : null)
      : jsonWithCors({ error, message }, status, corsHeaders);

    const hasPublishableKeys = project.apiKeys.some((k) => k.role === "publishable");
    if (hasPublishableKeys || publishableKey) {
      const matchedKey = await verifyApiKey(publishableKey, project.apiKeys, ["publishable"]);
      if (!matchedKey) {
        if (publishableKey && /^and_pub_[a-f0-9]{32}$/.test(publishableKey)) {
          const retry = await repairKeyMiss();
          if (retry) return retry;
        }
        return deny("unauthorized", "Missing or invalid publishable key.");
      }
    }

    let user: LiveUser | null = null;
    let expiresAt: number | null = null;
    if (token) {
      try {
        const verified = await verifyJwt(
          token,
          { projectId: project.id, authConfig: project.authConfig, signingSecret: project.signingSecret, managedSigningSecret: project.managedSigningSecret, protectedApp: project.protectedApp },
          { nowSec: Math.floor(now() / 1000), fetchImpl, scopedRealtime: scoped, streamUpgrade: !scoped && !document },
        );
        if (!local || document) await verifySandboxSigner(project);
        user = verified.user;
        expiresAt = verified.expiresAt;
      } catch (err) {
        if (err instanceof LiveError) {
          return deny(err.code, err.message, err.status);
        }
        return deny("unauthorized", "Invalid authentication token.");
      }
    } else if (scoped || (project.authConfig.mode !== "open" && !project.authConfig.allowAnonymous)) {
      return deny("unauthorized", "Authentication token required for this project.");
    }

    const wsRateLimited = enforceProjectRateLimit(project, now(), corsHeaders);
    if (wsRateLimited) return wsRateLimited;
    if (document) {
      try {
        return attachCorsToResponse(await openDocument(env, project, url, offeredV1Subprotocol, user, expiresAt), corsHeaders);
      } catch (err) {
        const known = err instanceof LiveError ? err : new LiveError("unavailable", "Failed to open the document.");
        return jsonWithCors({ error: known.code, message: known.message }, known.status, corsHeaders);
      }
    }

    const stream = user?.claims?.andromedusStream as StreamRouteClaim | undefined;
    let resolvedHub: string;
    try {
      if (stream) {
        checkStreamRoute(project, stream.hub, stream.locationHint);
        if (stream.hub !== url.searchParams.get("hub") || url.searchParams.has("shardKey"))
          return deny("forbidden", "Wrong stream hub.", 403);
      }
      resolvedHub = scoped ? socketHub(project, user, expiresAt, now()) : resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        topic: url.searchParams.get("topic"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
    } catch (err) {
      if (err instanceof LiveError) {
        return jsonWithCors({ error: err.code, message: err.message }, err.status, corsHeaders);
      }
      return jsonWithCors({ error: "invalid", message: "Invalid hub or shard parameters." }, 400, corsHeaders);
    }

    const forwardHeaders = new Headers(request.headers);
    for (const key of [...forwardHeaders.keys()]) {
      if (key.toLowerCase().startsWith("x-durango-live-")) {
        forwardHeaders.delete(key);
      }
    }
    if (local) {
      if (resolvedHub !== "global") return deny("invalid", "Preview requires the global hub.", 400);
      forwardHeaders.set(PREVIEW_HEADER, JSON.stringify(project).replace(/[^\x20-\x7e]/g,
        ch => "\\u" + ch.charCodeAt(0).toString(16).padStart(4, "0")));
    }
    forwardHeaders.set(INTERNAL_CONTEXT_HEADER, JSON.stringify(buildRuntimeContext(project, resolvedHub)));
    forwardHeaders.set(INTERNAL_BASE_URL_HEADER, projectBaseUrl(url, route, project));
    // Header values are bytes. Escape UTF-16 code units in profile names
    // and claims, including surrogate pairs, for JSON.parse on the hub.
    const serialized = JSON.stringify({ user, expiresAt }).replace(/[^\x20-\x7e]/g,
      ch => "\\u" + ch.charCodeAt(0).toString(16).padStart(4, "0"));
    forwardHeaders.set(INTERNAL_USER_HEADER, serialized);
    if (offeredV1Subprotocol) {
      forwardHeaders.set(INTERNAL_SUBPROTOCOL_HEADER, WS_SUBPROTOCOL_V1);
    }

    try {
      invalidateEdgeCacheForHub(project.id, resolvedHub);
      setBoundedMapEntry(wsActiveUntil, edgeHubKey(project.id, resolvedHub), now() + EDGE_WS_SUPPRESS_MS, MAX_WS_ACTIVE_ENTRIES);
      // These sockets cannot invoke functions. Avoid a cross-region deployment sync.
      if (!scoped && !stream && resolvedHub !== "global") {
        await ensureShardSynced(env, project, resolvedHub, now());
      }
      const stub = getHubStub(env, project, resolvedHub, stream?.locationHint);
      const forwardUrl = new URL("https://durango-live.internal/__live/ws");
      forwardUrl.search = url.search;
      const res = await stub.fetch(new Request(forwardUrl.toString(), { method: "GET", headers: forwardHeaders }));
      if (local && res.status === 403) invalidateProjectConfig(route.slug);
      if (local && res.status === 101) {
        if (source === "control") rememberPreviewRoute(project, nowMs);
        advertisePreview(env, project, ctx);
      }
      return attachCorsToResponse(res, corsHeaders);
    } catch (err) {
      if (err instanceof LiveError) {
        return jsonWithCors({ error: err.code, message: err.message }, err.status, corsHeaders);
      }
      return jsonWithCors({ error: "unavailable", message: "Failed to route WebSocket to hub." }, 503, corsHeaders);
    }
  }

  // 4b. Token-or-secret routes (signed upload, signed/public download, external workflow callbacks)
  const explicitServerKey =
    request.headers.get("x-andromedus-key")?.trim() ||
    request.headers.get("x-durango-live-key")?.trim() ||
    null;
  const bearerToken = extractBearerToken(request);
  const hasPublishableKeyHeader =
    request.headers.has("x-andromedus-publishable-key") ||
    request.headers.has("x-durango-publishable-key");
  // Browser /fn/* calls send a publishable key header plus a 3-part Bearer JWT.
  // Skip hashing JWTs as server API keys so they don't waste SHA-256 digests.
  const bearerLooksLikeJwt =
    bearerToken !== null &&
    /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/.test(bearerToken);
  const serverKey =
    explicitServerKey ||
    (hasPublishableKeyHeader && bearerLooksLikeJwt ? null : bearerToken);
  const deploymentGrant = serverKey && /^and_dp_[a-f0-9]{64}$/.test(serverKey) && !project.isAnonymous && (
    (request.method === "GET" && ["/schema", "/fn/manifest", "/fn/release", "/hosting/status"].includes(route.subpath)) ||
    (request.method === "POST" && ["/hosting/reserve", "/hosting/prepare", "/hosting/activate", "/hosting/revert"].includes(route.subpath)) ||
    (request.method === "PUT" && route.subpath.startsWith("/hosting/upload/"))
  );
  const verifyServer = async (target: LiveProjectConfig) => deploymentGrant
    ? !target.isAnonymous && await verifyApiKey(serverKey,
        (target.deployKeys ?? []).filter(key => Date.parse(key.expiresAt) > now()), ["deploy"])
    : await verifyApiKey(serverKey, target.apiKeys, ["server", "admin"]);
  let matchedServerKey = await verifyServer(project);
  if (!httpRoute && !matchedServerKey && serverKey && /^and_sec_[a-f0-9]{32}$/.test(serverKey)) {
    const retry = await repairKeyMiss();
    if (retry) return retry;
  }
  const previewId = request.headers.get("x-andromedus-preview");
  const hosting = route.subpath.startsWith("/hosting/");
  const hostingUpload = hosting && route.subpath.startsWith("/hosting/upload/") && request.method === "PUT";
  // A credential file can outlive a sandbox. Do not let a cached anonymous
  // config authorize deploying into a project that has since been claimed.
  // Immutable blob uploads cannot activate a release and are checked again
  // at publish, so a large build does not require one control lookup per file.
  if (previewId !== null && (!matchedServerKey || previewId !== project.id || !project.isAnonymous)) {
    return jsonWithCors({ error: "conflict", message: "Preview identity changed or project claimed." }, 409, corsHeaders);
  }
  // Never serve authenticated preview requests from the edge query cache.
  // The global hub is the single revocation point for local previews.
  const previewHub = local && previewCall
    ? getHubStub(env, project, "global") as HubRpcStub : undefined;
  const hubChecksAccess = !!previewHub;
  const verifyTarget =
    (deploymentGrant && (!hostingUpload || !matchedServerKey)) ||
    (matchedServerKey &&
    !hostingUpload &&
    ((cachedSandbox && !hubChecksAccess) ||
      previewId !== null ||
      hosting ||
      route.subpath === "/fn/deploy" ||
      route.subpath === "/recovery" ||
      route.subpath === "/fn/rollback"));
  if (verifyTarget) {
    // Throttle before control-plane I/O, including requests with a stale key.
    const limited = enforceProjectRateLimit(project, now(), corsHeaders);
    if (limited) return limited;
    try {
      const current = refreshed ?? await getProjectConfig(route.slug, env, { fetchImpl, now, bypassCache: true });
      if (!current || current.id !== project.id || ((cachedSandbox || previewId !== null) && !current.isAnonymous)) {
        return jsonWithCors({ error: "conflict", message: "Project identity changed or preview claimed." }, 409, corsHeaders);
      }
      matchedServerKey = await verifyServer(current);
      if (current.status !== "active" || !matchedServerKey) {
        return jsonWithCors({ error: "forbidden", message: "Project access revoked." }, 403, corsHeaders);
      }
      if ((current.isAnonymous || current.expiresAt) && !(Date.parse(current.expiresAt ?? "") > now())) {
        return jsonWithCors({ error: "project_expired", message: "Preview expired." }, 410, corsHeaders);
      }
      project = current;
    } catch {
      return jsonWithCors({ error: "unavailable", message: "Unable to verify deployment target." }, 503, corsHeaders);
    }
  }

  try {
    // Unauthenticated webhook surface. Never forward cookies, API keys, JWTs,
    // platform headers, or tenant-supplied active content on the API origin.
    if (httpRoute && ["POST","GET","PUT","PATCH","DELETE"].includes(request.method)) {
      const limited = enforceProjectRateLimit(project, now(), corsHeaders);
      if (limited) return limited;
      const headers: Record<string,string> = {};
      for (const key of ["content-type","stripe-signature","webhook-id","webhook-timestamp","webhook-signature","x-hub-signature-256"]) {
        const value = request.headers.get(key);
        if (value) headers[key] = value;
      }
      const args = { method:request.method, headers, url:url.origin + route.subpath.slice(5) + url.search,
        body: request.method === "GET" ? undefined : await readBoundedText(request, project.limits.maxPayloadBytes) };
      const isMutatingHttp = request.method !== "GET";
      if (isMutatingHttp) {
        invalidateEdgeCacheForHub(project.id, "global");
      }
      const res = await forwardRpc(env, project, "global", "POST", "/__live/fn/httpRouter",
        { call:{path:"@http", args}, user:null, server:false, baseUrl:projectBaseUrl(url, route, project) });
      if (isMutatingHttp) {
        invalidateEdgeCacheForHub(project.id, "global");
      }
      if (!res.ok) return attachCorsToResponse(res, corsHeaders);
      const {value,traceId} = await res.json<{value:{status:number;body:string;type?:string};traceId:string}>();
      if (!value || !Number.isInteger(value.status) || value.status < 200 || value.status > 599 || typeof value.body !== "string")
        throw new LiveError("invalid","Invalid HTTP handler response.");
      return attachCorsToResponse(new Response([204,205,304].includes(value.status) ? null : value.body, {
        status:value.status, headers:{
          "content-type": /^application\/json(?:;|$)/i.test(value.type ?? "") ? "application/json" : "text/plain; charset=utf-8",
          "cache-control":"no-store", "x-content-type-options":"nosniff", "content-security-policy":"default-src 'none'; sandbox",
          "x-andromedus-trace":traceId,
        },
      }), corsHeaders);
    }
    // Only the router decides caller identity and visibility. Do not forward
    // client-supplied identity headers or arbitrary routing fields to a hub.
    if (request.method === "POST" && ["/fn/query", "/fn/mutation", "/fn/action", "/fn/compute"].includes(route.subpath)) {
      let user: LiveUser | null = null;
      if (!matchedServerKey) {
        const pk = request.headers.get("x-andromedus-publishable-key") ?? request.headers.get("x-durango-publishable-key");
        if (!(await verifyApiKey(pk, project.apiKeys, ["publishable"]))) {
          if (pk && /^and_pub_[a-f0-9]{32}$/.test(pk.trim())) {
            const retry = await repairKeyMiss();
            if (retry) return retry;
          }
          throw new LiveError("unauthorized", "Missing or invalid publishable key.");
        }
        const token = extractBearerToken(request);
        if (token) {
          user = (await verifyJwt(token, { projectId: project.id, authConfig: project.authConfig, signingSecret: project.signingSecret, managedSigningSecret: project.managedSigningSecret, protectedApp: project.protectedApp },
            { nowSec: Math.floor(now() / 1000), fetchImpl })).user;
          if (!hubChecksAccess) await verifySandboxSigner(project);
        } else if (project.authConfig.mode !== "open" && !project.authConfig.allowAnonymous) {
          throw new LiveError("unauthorized", "Authentication token required for this project.");
        }
      }
      const limited = !verifyTarget && enforceProjectRateLimit(project, now(), corsHeaders);
      if (limited) return limited;
      // Registered callers may opt in after authentication. Public cache
      // entries must never contain caller-specific diagnostics.
      const trace = timing && (matchedServerKey || user) && (local || !project.isAnonymous) ? timing : undefined;
      trace?.authDone();
      const body = await readOptionalJsonObject(request, maxJsonBytesForProject(project));
      const targetHub = resolveHubName({
        hub: typeof body.hub === "string" ? body.hub : url.searchParams.get("hub"),
        shardKey: typeof body.shardKey === "string" ? body.shardKey : url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      trace?.dispatch();
      // Let unauthenticated public preview queries use the edge L1 read cache.
      if (hubChecksAccess && previewHub && (user || matchedServerKey || route.subpath !== "/fn/query")) {
        if (route.subpath === "/fn/compute" && !user && !matchedServerKey)
          throw new LiveError("unauthorized", "Sign in to use compute.");
        if (targetHub !== "global") throw new LiveError("invalid", "Preview requires the global hub.");
        const kind = route.subpath.slice(4) as "query" | "compute" | "mutation" | "action";
        const mutating = kind === "mutation" || kind === "action";
        if (mutating) {
          invalidateEdgeCacheForHub(project.id, targetHub);
          await flushEdgeHitsForHub(env, project.id, targetHub, false);
        }
        let response: Response | { status: number; json: string; timing?: HubTiming };
        try {
          response = await previewHub.previewInvokeRpc!(
            project, kind, body, user, Boolean(matchedServerKey), projectBaseUrl(url, route, project), true, !!trace,
          );
        } finally {
          if (mutating) invalidateEdgeCacheForHub(project.id, targetHub);
        }
        if (response.status === 403) invalidateProjectConfig(route.slug);
        if (response.status === 200) {
          if (source === "control") rememberPreviewRoute(project, nowMs);
          advertisePreview(env, project, ctx);
        }
        // Older hubs and large replies still use a streaming Response.
        if (response instanceof Response) {
          const out = attachCorsToResponse(response, corsHeaders);
          return trace ? trace.finish(out, source) : out;
        }
        const out = buildFnJsonResponse(response.json, response.status, origin, allowedOrigins, corsHeaders);
        return trace ? trace.finish(out, source, response.timing) : out;
      }
      if (route.subpath === "/fn/compute") {
        if (targetHub !== "global") throw new LiveError("invalid", "Compute requires the global hub.");
        if (!user && !matchedServerKey) throw new LiveError("unauthorized", "Sign in to use compute.");
        const out = attachCorsToResponse(await forwardRpc(env, project, targetHub, "POST", "/__live/fn/compute", {
          call: body, user, server: Boolean(matchedServerKey),
        }), corsHeaders);
        return trace ? trace.finish(out, source) : out;
      }
      const kind = route.subpath.slice("/fn/".length) as "query" | "mutation" | "action";
      const isServer = Boolean(matchedServerKey);
      const baseUrl = projectBaseUrl(url, route, project);
      const stub = getHubStub(env, project, targetHub) as HubRpcStub;
      const hubKey = edgeHubKey(project.id, targetHub);

      // Cache hits need no deployment metadata. Keep pre-sync on writes
      // and uncached fallback transports, and defer it for RPC reads.
      if (targetHub !== "global" && (kind !== "query" || typeof stub.fnInvokeRpc !== "function")) {
        await maybePreSyncShard(env, project, targetHub, now());
      }
      const finish = (out: Response) => trace ? trace.finish(out, source) : out;
      const invokeViaFetch = async () => {
        const send = () => forwardRpc(env, project, targetHub, "POST", "/__live" + route.subpath, {
          call: body, user, server: isServer, baseUrl,
        });
        let res = await send();
        if (targetHub !== "global" && res.status === 404 && res.headers.has("x-live-needs-deployment")) {
          await ensureShardSynced(env, project, targetHub, now(), true);
          res = await send();
        }
        return finish(attachCorsToResponse(res, corsHeaders));
      };

      if (kind !== "query") {
        // Strict linearizability: invalidate before and after mutation/action & flush pending L1 hits
        invalidateEdgeCacheForHub(project.id, targetHub);
        await flushEdgeHitsForHub(env, project.id, targetHub, false);
        try {
          if (typeof stub.fnInvokeRpc === "function") {
            let rpc = await stub.fnInvokeRpc(
              cachedRuntimeContext(project, targetHub),
              kind,
              body,
              user,
              isServer,
              baseUrl,
            );
            if (
              targetHub !== "global" &&
              rpc.status === 404 &&
              rpc.needsDeployment
            ) {
              await ensureShardSynced(env, project, targetHub, now(), true);
              rpc = await stub.fnInvokeRpc(
                cachedRuntimeContext(project, targetHub),
                kind,
                body,
                user,
                isServer,
                baseUrl,
              );
            }
            if (rpc.status === 200) rememberShardRelease(project.id, targetHub, rpc.release, now());
            return finish(buildFnJsonResponse(rpc.json, rpc.status, origin, allowedOrigins, corsHeaders));
          }
          return await invokeViaFetch();
        } finally {
          invalidateEdgeCacheForHub(project.id, targetHub);
        }
      }

      // Query path: Router-Level Singleflight + Linearizable Edge L1 Read Cache
      if (typeof stub.fnInvokeRpc === "function") {
        const fnPath = typeof body.path === "string" ? body.path : "";
        const edgeCacheEligible =
          !(project.isAnonymous && (user || isServer)) &&
          fnPath.length > 0 &&
          fnPath !== "@snapshot" &&
          body.expectedVersion === undefined &&
          body.expectedSubject === undefined &&
          body.subscription === undefined;
        let cacheKey: string | undefined;
        let serializedArgs: string | undefined;
        if (edgeCacheEligible) {
          try {
            serializedArgs = JSON.stringify(body.args ?? {});
          } catch {
            serializedArgs = undefined;
          }
          if (serializedArgs !== undefined) {
            const userKey = serializeCachePrincipal(user);
            cacheKey = `${project.id}\0${targetHub}\0${fnPath}\0${serializedArgs}\0${isServer ? "1" : "0"}\0${userKey}`;
          }
        }

        const queryNow = now();
        const wsSuppressed = queryNow < (wsActiveUntil.get(hubKey) ?? 0);

        if (cacheKey && !wsSuppressed) {
          const hit = edgeQueryCache.get(cacheKey, queryNow);
          if (hit && !hit.wsActive) {
            recordPendingEdgeHit(env, project, targetHub, queryNow, ctx);
            return finish(buildFnJsonResponse(hit.json, hit.status, origin, allowedOrigins, corsHeaders));
          }
        }

        // Opt-in regional Cache API lookup for unauthenticated public queries ($0 DO cost).
        // Excluded for anonymous/local previews so previewHub remains the single revocation point.
        const publicRegionalEligible =
          edgeCacheEligible &&
          serializedArgs !== undefined &&
          !project.isAnonymous &&
          !hubChecksAccess &&
          !user &&
          !isServer &&
          !explicitServerKey &&
          !request.headers.has("authorization") &&
          typeof caches !== "undefined" &&
          typeof caches.open === "function";
        let publicCacheReq: Request | undefined;
        let regionalCache: Cache | undefined;
        if (publicRegionalEligible) {
          try {
            regionalCache = await caches.open(PUBLIC_QUERY_CACHE_NAME);
            publicCacheReq = await publicQueryCacheRequest(
              url.origin,
              project.id,
              project.configVersion ?? 0,
              targetHub,
              fnPath,
              serializedArgs!,
            );
            const regionalHit = await regionalCache.match(publicCacheReq);
            // The provider can rewrite Cache-Control on retrieval. Only trust
            // our own metadata and never restart the TTL on an edge hit.
            const policy = regionalHit?.headers.get("x-query-policy");
            const storedAt = Number(regionalHit?.headers.get("x-query-stored-at"));
            const age = Math.floor((now() - storedAt) / 1000);
            const ttl = Number(policy?.match(/^public, max-age=(\d+)(?:, stale-while-revalidate=\d+)?$/)?.[1]);
            if (regionalHit && policy && storedAt > 0 && age >= 0 && age < ttl) {
              const hitBody = await regionalHit.text();
              const resHeaders = new Headers(corsHeaders);
              resHeaders.set("content-type", "application/json");
              resHeaders.set("cache-control", policy);
              resHeaders.set("age", String(age));
              resHeaders.set("x-andromedus-cache", "HIT");
              return new Response(hitBody, { status: 200, headers: resHeaders });
            }
          } catch {
            regionalCache = undefined;
            publicCacheReq = undefined;
          }
        }

        if (targetHub !== "global") await maybePreSyncShard(env, project, targetHub, now());
        const startGen = getHubGeneration(hubKey);
        let rpc = await stub.fnInvokeRpc!(
          cachedRuntimeContext(project, targetHub),
          kind,
          body,
          user,
          isServer,
          baseUrl,
        );
        if (
          targetHub !== "global" &&
          rpc.status === 404 &&
          rpc.needsDeployment
        ) {
          await ensureShardSynced(env, project, targetHub, now(), true);
          rpc = await stub.fnInvokeRpc!(
            cachedRuntimeContext(project, targetHub),
            kind,
            body,
            user,
            isServer,
            baseUrl,
          );
        }

        const doneNow = now();
        const sameGen = getHubGeneration(hubKey) === startGen;
        const storeRegional = Boolean(regionalCache && publicCacheReq && rpc.status === 200 && rpc.edgeCache);
        if (rpc.status === 200) rememberShardRelease(project.id, targetHub, rpc.release, doneNow);
        if (rpc.wsActive) {
          wsActiveUntil.set(hubKey, doneNow + EDGE_WS_SUPPRESS_MS);
          invalidateEdgeCacheForHub(project.id, targetHub);
        } else {
          if (rpc.wsActive === false) {
            wsActiveUntil.delete(hubKey);
          }
          // Skip isolate L1 insertion when stored in the regional Cache API so back-to-back
          // requests on the same isolate hit the regional cache with public Cache-Control
          // and $0 DO hit-flush overhead instead of being shadowed by L1.
          if (
            !storeRegional &&
            cacheKey &&
            rpc.status === 200 &&
            rpc.cacheable &&
            sameGen
          ) {
            edgeQueryCache.set(cacheKey, {
              status: rpc.status,
              json: rpc.json,
              cachedAt: doneNow,
              size: rpc.json.length * 2,
              hubKey,
              wsActive: false,
              tables: rpc.tables,
              release: rpc.release,
              commitSeq: rpc.commitSeq,
            });
          }
        }

        if (storeRegional && sameGen) {
          const cc = formatEdgeCacheControl(rpc.edgeCache!);
          const putTask = Promise.resolve()
            .then(() =>
              regionalCache!.put(
                publicCacheReq!,
                new Response(rpc.json, {
                  status: 200,
                  headers: {
                    "content-type": "application/json", "cache-control": cc,
                    "x-query-policy": cc, "x-query-stored-at": String(doneNow),
                  },
                }),
              ),
            )
            .catch(() => {});
          if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(putTask);
          else await putTask;
          const resHeaders = new Headers(corsHeaders);
          resHeaders.set("content-type", "application/json");
          resHeaders.set("cache-control", cc);
          resHeaders.set("x-andromedus-cache", "MISS");
          const cachedOut = new Response(rpc.json, { status: 200, headers: resHeaders });
          return trace ? trace.finish(cachedOut, source) : cachedOut;
        }

        const out = buildFnJsonResponse(rpc.json, rpc.status, origin, allowedOrigins, corsHeaders);
        return finish(out);
      }

      return await invokeViaFetch();
    }

    // POST /storage/upload (?token=... OR server API key; streams raw binary body to DO)
    if (route.subpath === "/storage/upload" && request.method === "POST") {
      const uploadToken = url.searchParams.get("token")?.trim() || null;
      if (!matchedServerKey && !uploadToken) {
        return jsonWithCors(
          { error: "unauthorized", message: "Signed upload token or server API key required." },
          401,
          corsHeaders,
        );
      }
      let tokenMaxBytes: number | null = null;
      let tokenHub: string | null = null;
      if (!matchedServerKey && uploadToken) {
        const claims = await verifyHmacToken<{
          kind?: string;
          projectId?: string;
          hub?: string;
          maxBytes?: number;
        }>(uploadToken, project.signingSecret, now());
        await verifySandboxSigner(project);
        if (
          claims.kind !== "upload" ||
          claims.projectId !== project.id ||
          (claims.hub !== undefined && typeof claims.hub !== "string")
        ) {
          return jsonWithCors({ error: "unauthorized", message: "Invalid upload token scope." }, 401, corsHeaders);
        }
        tokenHub = claims.hub ?? "global";
        if (typeof claims.maxBytes === "number" && Number.isFinite(claims.maxBytes) && claims.maxBytes > 0) {
          tokenMaxBytes = Math.floor(claims.maxBytes);
        }
      }
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      if (tokenHub !== null && tokenHub !== hub) {
        return jsonWithCors({ error: "unauthorized", message: "Upload token hub mismatch." }, 401, corsHeaders);
      }
      const uploadRateLimited = enforceProjectRateLimit(project, now(), corsHeaders);
      if (uploadRateLimited) return uploadRateLimited;

      const contentLen = Number(request.headers.get("content-length"));
      let maxUploadBytes = Math.min(MAX_SINGLE_UPLOAD_BYTES, project.limits.maxStorageBytes);
      if (tokenMaxBytes !== null) {
        maxUploadBytes = Math.min(maxUploadBytes, tokenMaxBytes);
      }
      if (Number.isFinite(contentLen) && contentLen > maxUploadBytes) {
        throw new LiveError(
          "payload_too_large",
          `Upload size (${contentLen} bytes) exceeds maximum allowed upload size (${maxUploadBytes} bytes).`,
          413,
        );
      }
      const metadata = matchedServerKey && !uploadToken ? request.headers.get("x-andromedus-metadata") : null;
      const res = await forwardRawToHub(
        env,
        project,
        hub,
        "POST",
        `/__live/storage/upload${url.search}`,
        request,
        matchedServerKey ? {
          [INTERNAL_SECRET_AUTHED_HEADER]: "1",
          ...(metadata !== null && { "x-andromedus-metadata": metadata }),
        } : undefined,
      );
      return attachCorsToResponse(res, corsHeaders);
    }

    // GET /storage/files/:id (?token=... OR server API key OR public file)
    const publicStorageFileMatch = /^\/storage\/files\/([^/]+)$/.exec(route.subpath);
    if (publicStorageFileMatch && request.method === "GET") {
      const storageId = decodePathParamOrThrow(publicStorageFileMatch[1]!);
      const downloadToken = url.searchParams.get("token")?.trim() || null;
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      if (matchedServerKey) {
        const dlRateLimited = enforceProjectRateLimit(project, now(), corsHeaders);
        if (dlRateLimited) return dlRateLimited;
      } else if (downloadToken) {
        const claims = await verifyHmacToken<{
          kind?: string;
          projectId?: string;
          storageId?: string;
          hub?: string;
        }>(downloadToken, project.signingSecret, now());
        await verifySandboxSigner(project);
        const expectedHub = claims.hub ?? "global";
        if (
          claims.kind !== "download" ||
          claims.projectId !== project.id ||
          claims.storageId !== storageId ||
          expectedHub !== hub
        ) {
          return jsonWithCors(
            { error: "unauthorized", message: "Download token does not match requested file or hub." },
            401,
            corsHeaders,
          );
        }
        const dlRateLimited = enforceProjectRateLimit(project, now(), corsHeaders);
        if (dlRateLimited) return dlRateLimited;
      } else {
        const publicRate = checkPublicDownloadRateLimit(project, getClientIp(), now());
        if (!publicRate.allowed) {
          return jsonWithCors(
            {
              error: "limit_exceeded",
              message:
                publicRate.scope === "project"
                  ? `Project public download rate limit exceeded (${publicRate.limit} requests/min). Retry shortly.`
                  : `Public download rate limit exceeded (${publicRate.limit} requests/min per IP). Retry shortly.`,
            },
            429,
            corsHeaders,
            { "retry-after": String(publicRate.retryAfterSeconds) },
          );
        }
      }
      const sanitizedSearch = buildSanitizedDownloadSearch(url);
      const res = await forwardRawToHub(
        env,
        project,
        hub,
        "GET",
        `/__live/storage/files/${encodeURIComponent(storageId)}${sanitizedSearch}`,
        request,
        matchedServerKey ? { [INTERNAL_SECRET_AUTHED_HEADER]: "1" } : undefined,
      );
      return attachCorsToResponse(res, corsHeaders);
    }

    // POST /workflows/:id/callback/:stepName (?token=... / X-Andromedus-Callback-Token / Bearer callback token OR server API key)
    const wfCallbackMatch = /^\/workflows\/([^/]+)\/callback\/([^/]+)$/.exec(route.subpath);
    if (wfCallbackMatch && request.method === "POST") {
      const workflowId = validateWorkflowId(decodePathParamOrThrow(wfCallbackMatch[1]!));
      const stepName = decodePathParamOrThrow(wfCallbackMatch[2]!);
      const callbackToken =
        url.searchParams.get("token")?.trim() ||
        request.headers.get("x-andromedus-callback-token")?.trim() ||
        (!matchedServerKey ? extractBearerToken(request) : null);
      if (!matchedServerKey && !callbackToken) {
        return jsonWithCors(
          { error: "unauthorized", message: "Valid callback token or server API key required." },
          401,
          corsHeaders,
        );
      }
      // A token always identifies the dispatching hub. Never route a
      // token-authenticated callback by untrusted body or URL fields.
      let callbackHub: string | undefined;
      if (callbackToken) {
        const claims = await verifyHmacToken<{
          kind?: string;
          projectId?: string;
          workflowId?: string;
          stepName?: string;
          hub?: string;
        }>(callbackToken, project.signingSecret, now());
        await verifySandboxSigner(project);
        if (
          claims.kind !== "workflow_callback" ||
          claims.projectId !== project.id ||
          claims.workflowId !== workflowId ||
          claims.stepName !== stepName ||
          (claims.hub !== undefined && !listPossibleProjectHubs(project.limits.maxShards).includes(claims.hub))
        ) {
          return jsonWithCors(
            { error: "unauthorized", message: "Callback token does not match workflow step." },
            401,
            corsHeaders,
          );
        }
        // Tokens minted before hub binding used ID-based routing.
        callbackHub = claims.hub ?? resolveBoundedHubForKey(`wf:${workflowId}`, project.limits.maxShards);
      }
      const cbRateLimited = enforceProjectRateLimit(project, now(), corsHeaders);
      if (cbRateLimited) return cbRateLimited;

      const body = await readOptionalJsonObject(request, maxJsonBytesForProject(project));
      const hub = callbackHub ?? workflowHub(workflowId, url, body, project);
      const extraHeaders: Record<string, string> = {};
      if (matchedServerKey && !callbackToken) {
        extraHeaders[INTERNAL_SECRET_AUTHED_HEADER] = "1";
      }
      if (callbackToken) {
        extraHeaders["x-andromedus-callback-token"] = callbackToken;
      }
      const res = await forwardRpc(
        env,
        project,
        hub,
        "POST",
        `/__live/workflows/${encodeURIComponent(workflowId)}/callback/${encodeURIComponent(stepName)}`,
        body,
        extraHeaders,
      );
      return attachCorsToResponse(res, corsHeaders);
    }
  } catch (err) {
    if (err instanceof LiveError) {
      return jsonWithCors({ error: err.code, message: err.message, ...(err.details ?? {}) }, err.status, corsHeaders);
    }
    const message = err instanceof Error ? err.message : "Internal Durango Live error.";
    return jsonWithCors({ error: "invalid", message }, 400, corsHeaders);
  }

  // 5. Server HTTP API (requires server or admin API key)
  if (!matchedServerKey) {
    return jsonWithCors(
      { error: "unauthorized", message: "Valid server or admin API key required." },
      401,
      corsHeaders,
    );
  }

  // The separate upload allowance covers 512 assets without exhausting the
  // anonymous app's 300/minute API budget.
  const serverRateLimited = !verifyTarget && enforceProjectRateLimit(
    hostingUpload ? { ...project, id: "hosting:" + project.id, isAnonymous: false, tier: "free" } : project,
    now(), corsHeaders,
  );
  if (serverRateLimited) return serverRateLimited;

  const maxJsonBytes = maxJsonBytesForProject(project);

  try {
    if (request.method === "POST" && ["/fn/deploy", "/fn/rollback"].includes(route.subpath)) {
      const payload = await readOptionalJsonObject(request, 2 * 1024 * 1024);
      invalidateEdgeCacheForProject(project.id);
      await flushEdgeHitsForProject(env, project.id, false);
      const res = await forwardRpc(env, project, "global", "POST", "/__live" + route.subpath, payload, {
        [INTERNAL_SECRET_AUTHED_HEADER]: "1",
      });
      if (res.ok) {
        const out = (await res.clone().json().catch(() => null)) as { release?: string } | null;
        const activeShards = getActiveSyncedShards(project.id);
        const changedAt = now();
        onProjectDeploymentChanged(project.id, out?.release ?? null, changedAt);
        pushDeploymentToActiveShards(env, project, activeShards, changedAt, ctx);
      } else {
        invalidateEdgeCacheForProject(project.id);
      }
      return attachCorsToResponse(res, corsHeaders);
    }
    if (request.method === "GET" && ["/fn/logs", "/fn/manifest", "/fn/release"].includes(route.subpath)) {
      const res = await forwardRpc(
        env,
        project,
        "global",
        "GET",
        "/__live" + route.subpath + url.search,
        undefined,
        { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
      );
      return attachCorsToResponse(res, corsHeaders);
    }
    if (hosting) {
      const activating = route.subpath === "/hosting/activate" || route.subpath === "/hosting/revert";
      if (activating) {
        invalidateEdgeCacheForProject(project.id);
        await flushEdgeHitsForProject(env, project.id, false);
      }
      const res = await hostingRequest(env, project, route.subpath, request, matchedServerKey.role === "deploy" ? matchedServerKey.id : undefined);
      if (activating) {
        const out = res.ok ? await res.clone().json<{ backendRelease?: string }>().catch(() => null) : null;
        if (out?.backendRelease) onProjectDeploymentChanged(project.id, out.backendRelease, now());
        else onProjectDeploymentChanged(project.id, null, now());
      }
      return attachCorsToResponse(res, corsHeaders);
    }

    // GET /stats
    if (route.subpath === "/stats" && request.method === "GET") {
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        topic: url.searchParams.get("topic"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(env, project, hub, "GET", "/__live/stats");
      return attachCorsToResponse(res, corsHeaders);
    }

    // GET /presence
    if (route.subpath === "/presence" && request.method === "GET") {
      const topic = url.searchParams.get("topic") ?? "";
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        topic,
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(
        env,
        project,
        hub,
        "GET",
        `/__live/presence?topic=${encodeURIComponent(topic)}`,
      );
      return attachCorsToResponse(res, corsHeaders);
    }

    if (scoped && request.method === "POST") {
      const config = project;
      const send = (hub: string, path: string, payload: unknown) => forwardRpc(env, config, hub, "POST", path, payload);
      if (route.subpath === "/scope") {
        const body = await readOptionalJsonObject(request, Math.min(maxJsonBytes, 16_384));
        return jsonWithCors(await applyGrant(project, body, send), 200, corsHeaders);
      }
      if (route.subpath !== "/tokens") await rememberRing(project, send);
    }

    // POST /docs/get|change|delete|list: live documents (docs-routes.ts)
    const documentAction = /^\/docs\/(get|change|delete|list)$/.exec(route.subpath)?.[1];
    if (documentAction && request.method === "POST") {
      const body = await readOptionalJsonObject(request, DOC_MAX_MESSAGE_BYTES);
      return attachCorsToResponse(await documentRequest(env, project, documentAction, body), corsHeaders);
    }

    if (route.subpath === "/stream-sessions" && request.method === "POST") {
      const body = await readOptionalJsonObject(request, Math.min(maxJsonBytes, 4096));
      return jsonWithCors(await issueStreamSession(project, body, now()), 200, corsHeaders);
    }

    // POST /tokens: short-lived client tokens granting topics (client-tokens.ts)
    if (route.subpath === "/tokens" && request.method === "POST") {
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      if (scoped) {
        scopedTopics(body.topics);
        const jti = crypto.randomUUID();
        const issued = await mintClientToken(project, body, now(), jti);
        return jsonWithCors({ ...issued, jti }, 200, corsHeaders);
      }
      return jsonWithCors(await mintClientToken(project, body, now()), 200, corsHeaders);
    }

    // POST /publish
    if (route.subpath === "/publish" && request.method === "POST") {
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const hub = scoped ? scopedHub(project, body.topic) : resolveHubName({
        hub: typeof body.hub === "string" ? body.hub : undefined,
        shardKey: typeof body.shardKey === "string" ? body.shardKey : undefined,
        topic: typeof body.topic === "string" ? body.topic : undefined,
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(env, project, hub, "POST", "/__live/publish", {
        topic: body.topic,
        event: body.event,
        payload: body.payload ?? null,
        ...(body.ephemeral === true ? { ephemeral: true } : {}),
      });
      return attachCorsToResponse(res, corsHeaders);
    }

    // POST /publish/batch
    if (route.subpath === "/publish/batch" && request.method === "POST") {
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const rawItems = body.items;
      if (!Array.isArray(rawItems) || rawItems.length === 0) {
        throw new LiveError("invalid", "publish/batch requires a non-empty items array.");
      }
      if (rawItems.length > MAX_PUBLISH_BATCH_ITEMS) {
        throw new LiveError(
          "invalid",
          `publish/batch accepts at most ${MAX_PUBLISH_BATCH_ITEMS} items per request.`,
        );
      }

      const defaultEphemeral = body.ephemeral === true;
      const defaultHub = typeof body.hub === "string" ? body.hub : url.searchParams.get("hub") ?? undefined;
      const defaultShardKey =
        typeof body.shardKey === "string" ? body.shardKey : url.searchParams.get("shardKey") ?? undefined;

      type IndexedBatchItem = {
        index: number;
        item: { topic: string; event: string; payload: unknown; ephemeral?: boolean };
      };
      const byHub = new Map<string, IndexedBatchItem[]>();

      for (let i = 0; i < rawItems.length; i++) {
        const raw = rawItems[i];
        if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
          throw new LiveError("invalid", `publish/batch item at index ${i} must be an object.`);
        }
        const rec = raw as Record<string, unknown>;
        if (typeof rec.topic !== "string" || !rec.topic.trim()) {
          throw new LiveError("invalid", `publish/batch item at index ${i} requires a non-empty topic.`);
        }
        if (typeof rec.event !== "string" || !rec.event.trim()) {
          throw new LiveError("invalid", `publish/batch item at index ${i} requires a non-empty event name.`);
        }
        const itemHub = typeof rec.hub === "string" ? rec.hub : undefined;
        const itemShardKey = typeof rec.shardKey === "string" ? rec.shardKey : undefined;
        const hub = scoped ? scopedHub(project, rec.topic) : resolveHubName({
          hub: itemHub ?? (itemShardKey ? undefined : defaultHub),
          shardKey: itemShardKey ?? (itemHub ? undefined : defaultShardKey),
          topic: rec.topic,
          shardConfig: project.shardConfig,
          maxShards: project.limits.maxShards,
        });
        const ephemeral = typeof rec.ephemeral === "boolean" ? rec.ephemeral : defaultEphemeral;
        const list = byHub.get(hub) ?? [];
        list.push({
          index: i,
          item: {
            topic: rec.topic,
            event: rec.event,
            payload: rec.payload ?? null,
            ...(ephemeral ? { ephemeral: true } : {}),
          },
        });
        byHub.set(hub, list);
      }

      if (byHub.size === 1) {
        const first = byHub.entries().next().value;
        if (first) {
          const [hub, entries] = first;
          const res = await forwardRpc(env, project, hub, "POST", "/__live/publish/batch", {
            items: entries.map((e) => e.item),
          });
          return attachCorsToResponse(res, corsHeaders);
        }
      }

      const hubEntries = [...byHub.entries()];
      const results = new Array<{ seq: number; delivered: number }>(rawItems.length);
      let totalDelivered = 0;

      for (let i = 0; i < hubEntries.length; i += FANOUT_BATCH_SIZE) {
        const slice = hubEntries.slice(i, i + FANOUT_BATCH_SIZE);
        const responses = await Promise.all(
          slice.map(async ([hub, entries]) => ({
            entries,
            res: await forwardRpc(env, project, hub, "POST", "/__live/publish/batch", {
              items: entries.map((e) => e.item),
            }),
          })),
        );
        for (const { entries, res } of responses) {
          if (!res.ok) {
            return attachCorsToResponse(res, corsHeaders);
          }
          const data = (await res.json()) as {
            results: Array<{ seq: number; delivered: number }>;
            delivered: number;
          };
          for (let j = 0; j < entries.length; j++) {
            results[entries[j]!.index] = data.results[j]!;
          }
          totalDelivered += data.delivered;
        }
      }

      return jsonWithCors({ results, delivered: totalDelivered }, 200, corsHeaders);
    }

    // POST /invalidate
    if (route.subpath === "/invalidate" && request.method === "POST") {
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const rawTopics = body.topics ?? (typeof body.topic === "string" ? [body.topic] : undefined);
      if (!Array.isArray(rawTopics) || rawTopics.length === 0) {
        throw new LiveError("invalid", "invalidate requires a non-empty topics array (or topic string).");
      }
      if (rawTopics.length > MAX_INVALIDATE_TOPICS) {
        throw new LiveError("invalid", `invalidate accepts at most ${MAX_INVALIDATE_TOPICS} topics per request.`);
      }
      const explicitHub = typeof body.hub === "string" ? body.hub : undefined;
      const explicitShardKey = typeof body.shardKey === "string" ? body.shardKey : undefined;

      if (!scoped && (
        explicitHub ||
        explicitShardKey ||
        project.shardConfig.strategy !== "auto" ||
        project.shardConfig.shardCount <= 1
      )) {
        const hub = resolveHubName({
          hub: explicitHub,
          shardKey: explicitShardKey,
          topic: typeof rawTopics[0] === "string" ? rawTopics[0] : undefined,
          shardConfig: project.shardConfig,
          maxShards: project.limits.maxShards,
        });
        const res = await forwardRpc(env, project, hub, "POST", "/__live/invalidate", { topics: rawTopics });
        return attachCorsToResponse(res, corsHeaders);
      }

      // Auto-sharding: group topics by target shard and fan out
      const byHub = new Map<string, string[]>();
      for (const t of rawTopics) {
        if (typeof t !== "string") {
          throw new LiveError("invalid", "Each topic in invalidate must be a string.");
        }
        const hub = scoped ? scopedHub(project, t) : resolveHubName({
          topic: t,
          shardConfig: project.shardConfig,
          maxShards: project.limits.maxShards,
        });
        const list = byHub.get(hub) ?? [];
        list.push(t);
        byHub.set(hub, list);
      }

      const mergedSeqs: Record<string, number> = {};
      let mergedDelivered = 0;
      const hubEntries = [...byHub.entries()];
      const FANOUT_BATCH_SIZE = 16;
      for (let i = 0; i < hubEntries.length; i += FANOUT_BATCH_SIZE) {
        const slice = hubEntries.slice(i, i + FANOUT_BATCH_SIZE);
        const responses = await Promise.all(
          slice.map(async ([hub, topics]) =>
            forwardRpc(env, project, hub, "POST", "/__live/invalidate", { topics }),
          ),
        );
        for (const res of responses) {
          if (!res.ok) {
            return attachCorsToResponse(res, corsHeaders);
          }
          const data = (await res.json()) as { seqs: Record<string, number>; delivered: number };
          Object.assign(mergedSeqs, data.seqs);
          mergedDelivered += data.delivered;
        }
      }
      return jsonWithCors({ seqs: mergedSeqs, delivered: mergedDelivered }, 200, corsHeaders);
    }

    // POST /state/*
    if (POST_STATE_ROUTES.has(route.subpath) && request.method === "POST") {
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const hub = resolveHubName({
        hub: typeof body.hub === "string" ? body.hub : undefined,
        shardKey: typeof body.shardKey === "string" ? body.shardKey : undefined,
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(env, project, hub, "POST", `/__live${route.subpath}`, body);
      return attachCorsToResponse(res, corsHeaders);
    }

    // POST /jobs/*
    if (POST_JOB_ROUTES.has(route.subpath) && request.method === "POST") {
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const hub = resolveHubName({
        hub: typeof body.hub === "string" ? body.hub : undefined,
        shardKey: typeof body.shardKey === "string" ? body.shardKey : undefined,
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(env, project, hub, "POST", `/__live${route.subpath}`, body);
      return attachCorsToResponse(res, corsHeaders);
    }

    // POST /queues/*
    if (POST_QUEUE_ROUTES.has(route.subpath) && request.method === "POST") {
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const queueName = typeof body.queue === "string" ? validateQueueName(body.queue) : "";
      if (!queueName) {
        throw new LiveError("invalid", "Queue endpoint requires a valid queue name.");
      }
      let hub: string;
      if (typeof body.hub === "string" && body.hub.trim()) {
        hub = resolveHubName({
          hub: body.hub,
          shardConfig: project.shardConfig,
          maxShards: project.limits.maxShards,
        });
      } else if (typeof body.shardKey === "string" && body.shardKey.trim()) {
        hub = resolveHubName({
          shardKey: body.shardKey,
          shardConfig: project.shardConfig,
          maxShards: project.limits.maxShards,
        });
      } else {
        hub = resolveBoundedHubForKey(`queue:${queueName}`, project.limits.maxShards);
      }
      const res = await forwardRpc(env, project, hub, "POST", `/__live${route.subpath}`, body);
      return attachCorsToResponse(res, corsHeaders);
    }

    // POST /workflows/*
    if (POST_WORKFLOW_ROUTES.has(route.subpath) && request.method === "POST") {
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      let workflowId: string;
      if (route.subpath === "/workflows/create") {
        workflowId =
          typeof body.id === "string" && body.id.trim()
            ? validateWorkflowId(body.id.trim())
            : crypto.randomUUID();
        body.id = workflowId;
      } else {
        if (typeof body.id !== "string" || !body.id.trim()) {
          throw new LiveError("invalid", "Workflow endpoint requires an instance id.");
        }
        workflowId = validateWorkflowId(body.id.trim());
      }
      // Hosted workflows live beside their creating mutation. Keep the legacy
      // ID-based route for clients that do not select an explicit hub.
      const hub = workflowHub(workflowId, url, body, project);
      const res = await forwardRpc(env, project, hub, "POST", `/__live${route.subpath}`, body);
      return attachCorsToResponse(res, corsHeaders);
    }

    // GET /schema, /schema/history, /snapshots, /manifest, /cdc/status, /reactivity/stats
    if (GET_SCHEMA_MANIFEST_ROUTES.has(route.subpath) && request.method === "GET") {
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(env, project, hub, "GET", `/__live${route.subpath}${url.search}`);
      return attachCorsToResponse(res, corsHeaders);
    }

    // POST /schema/apply, /manifest, /db/query, /db/mutate, /db/search, /db/vector-search, /snapshots/create, /snapshots/restore, /obs/run
    if (POST_DB_SCHEMA_MANIFEST_ROUTES.has(route.subpath) && request.method === "POST") {
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const hub = resolveHubName({
        hub: typeof body.hub === "string" ? body.hub : url.searchParams.get("hub"),
        shardKey: typeof body.shardKey === "string" ? body.shardKey : url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const mutatesHub =
        route.subpath === "/db/mutate" ||
        route.subpath === "/schema/apply" ||
        route.subpath === "/snapshots/restore" ||
        route.subpath === "/cdc/ingest";
      if (mutatesHub) {
        invalidateEdgeCacheForHub(project.id, hub);
        await flushEdgeHitsForHub(env, project.id, hub, false);
      }
      try {
        const res = await forwardRpc(env, project, hub, "POST", `/__live${route.subpath}`, body, {
          [INTERNAL_SECRET_AUTHED_HEADER]: "1",
        });
        return attachCorsToResponse(res, corsHeaders);
      } finally {
        if (mutatesHub) {
          invalidateEdgeCacheForHub(project.id, hub);
        }
      }
    }

    // POST /snapshots/:id/restore
    const snapshotRestoreMatch = /^\/snapshots\/([^/]+)\/restore$/.exec(route.subpath);
    if (snapshotRestoreMatch && request.method === "POST") {
      const snapshotId = decodePathParamOrThrow(snapshotRestoreMatch[1]!);
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const hub = resolveHubName({
        hub: typeof body.hub === "string" ? body.hub : url.searchParams.get("hub"),
        shardKey: typeof body.shardKey === "string" ? body.shardKey : url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      invalidateEdgeCacheForHub(project.id, hub);
      await flushEdgeHitsForHub(env, project.id, hub, false);
      try {
        const res = await forwardRpc(env, project, hub, "POST", "/__live/snapshots/restore", {
          ...body,
          snapshotId,
        });
        return attachCorsToResponse(res, corsHeaders);
      } finally {
        invalidateEdgeCacheForHub(project.id, hub);
      }
    }

    // Phase 4: Secret-key Storage routes
    if (route.subpath === "/storage/upload-url" && request.method === "POST") {
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const hub = resolveHubName({
        hub: typeof body.hub === "string" ? body.hub : url.searchParams.get("hub"),
        shardKey: typeof body.shardKey === "string" ? body.shardKey : url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(env, project, hub, "POST", "/__live/storage/upload-url", {
        ...body,
        baseUrl: projectBaseUrl(url, route, project),
      });
      return attachCorsToResponse(res, corsHeaders);
    }

    if (route.subpath === "/storage/files" && request.method === "GET") {
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(env, project, hub, "GET", `/__live/storage/files${url.search}`);
      return attachCorsToResponse(res, corsHeaders);
    }

    if (route.subpath === "/storage/multipart/create" && request.method === "POST") {
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const hub = resolveHubName({
        hub: typeof body.hub === "string" ? body.hub : undefined,
        shardKey: typeof body.shardKey === "string" ? body.shardKey : undefined,
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(env, project, hub, "POST", "/__live/storage/multipart/create", body);
      return attachCorsToResponse(res, corsHeaders);
    }

    const mpPartMatch = /^\/storage\/multipart\/([^/]+)\/part\/(\d+)$/.exec(route.subpath);
    if (mpPartMatch && request.method === "PUT") {
      const contentLen = Number(request.headers.get("content-length"));
      const maxPartBytes = Math.min(MAX_SINGLE_UPLOAD_BYTES, project.limits.maxStorageBytes);
      if (Number.isFinite(contentLen) && contentLen > maxPartBytes) {
        throw new LiveError(
          "payload_too_large",
          `Multipart part size (${contentLen} bytes) exceeds maximum allowed size (${maxPartBytes} bytes).`,
          413,
        );
      }
      const uploadId = decodePathParamOrThrow(mpPartMatch[1]!);
      const partNumber = mpPartMatch[2]!;
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRawToHub(
        env,
        project,
        hub,
        "PUT",
        `/__live/storage/multipart/${encodeURIComponent(uploadId)}/part/${partNumber}`,
        request,
      );
      return attachCorsToResponse(res, corsHeaders);
    }

    const mpCompleteMatch = /^\/storage\/multipart\/([^/]+)\/complete$/.exec(route.subpath);
    if (mpCompleteMatch && request.method === "POST") {
      const uploadId = decodePathParamOrThrow(mpCompleteMatch[1]!);
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const hub = resolveHubName({
        hub: typeof body.hub === "string" ? body.hub : url.searchParams.get("hub"),
        shardKey: typeof body.shardKey === "string" ? body.shardKey : url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(
        env,
        project,
        hub,
        "POST",
        `/__live/storage/multipart/${encodeURIComponent(uploadId)}/complete`,
        body,
      );
      return attachCorsToResponse(res, corsHeaders);
    }

    const mpAbortMatch = /^\/storage\/multipart\/([^/]+)$/.exec(route.subpath);
    if (mpAbortMatch && request.method === "DELETE") {
      const uploadId = decodePathParamOrThrow(mpAbortMatch[1]!);
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(
        env,
        project,
        hub,
        "DELETE",
        `/__live/storage/multipart/${encodeURIComponent(uploadId)}`,
      );
      return attachCorsToResponse(res, corsHeaders);
    }

    const storageMetaMatch = /^\/storage\/files\/([^/]+)\/metadata$/.exec(route.subpath);
    if (storageMetaMatch && request.method === "GET") {
      const storageId = decodePathParamOrThrow(storageMetaMatch[1]!);
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(
        env,
        project,
        hub,
        "GET",
        `/__live/storage/files/${encodeURIComponent(storageId)}/metadata`,
      );
      return attachCorsToResponse(res, corsHeaders);
    }

    const storageUrlMatch = /^\/storage\/files\/([^/]+)\/url$/.exec(route.subpath);
    if (storageUrlMatch && request.method === "POST") {
      const storageId = decodePathParamOrThrow(storageUrlMatch[1]!);
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const hub = resolveHubName({
        hub: typeof body.hub === "string" ? body.hub : url.searchParams.get("hub"),
        shardKey: typeof body.shardKey === "string" ? body.shardKey : url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(
        env,
        project,
        hub,
        "POST",
        `/__live/storage/files/${encodeURIComponent(storageId)}/url`,
        { ...body, baseUrl: projectBaseUrl(url, route, project) },
      );
      return attachCorsToResponse(res, corsHeaders);
    }

    const storageDeleteMatch = /^\/storage\/files\/([^/]+)$/.exec(route.subpath);
    if (storageDeleteMatch && request.method === "DELETE") {
      const storageId = decodePathParamOrThrow(storageDeleteMatch[1]!);
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(
        env,
        project,
        hub,
        "DELETE",
        `/__live/storage/files/${encodeURIComponent(storageId)}`,
      );
      return attachCorsToResponse(res, corsHeaders);
    }

    // POST /workflows/:id/dispatch-external
    const wfDispatchMatch = /^\/workflows\/([^/]+)\/dispatch-external$/.exec(route.subpath);
    if (wfDispatchMatch && request.method === "POST") {
      const workflowId = validateWorkflowId(decodePathParamOrThrow(wfDispatchMatch[1]!));
      const body = await readOptionalJsonObject(request, maxJsonBytes);
      const hub = workflowHub(workflowId, url, body, project);
      const res = await forwardRpc(
        env,
        project,
        hub,
        "POST",
        `/__live/workflows/${encodeURIComponent(workflowId)}/dispatch-external`,
        { ...body, baseUrl: projectBaseUrl(url, route, project) },
      );
      return attachCorsToResponse(res, corsHeaders);
    }

    return jsonWithCors({ error: "not_found", message: "Unknown Durango Live API route." }, 404, corsHeaders);
  } catch (err) {
    if (err instanceof LiveError) {
      return jsonWithCors({ error: err.code, message: err.message, ...(err.details ?? {}) }, err.status, corsHeaders);
    }
    const message = err instanceof Error ? err.message : "Internal Durango Live error.";
    return jsonWithCors({ error: "invalid", message }, 400, corsHeaders);
  }
}
