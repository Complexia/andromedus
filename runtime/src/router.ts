import {
  buildCorsHeaders,
  isOriginAllowed,
  timingSafeEqualStrings,
  verifyApiKey,
  verifyJwt,
} from "./auth";
import { getProjectConfig, invalidateProjectConfig } from "./config-store";
import { validateQueueName, validateWorkflowId } from "./hub-core";
import { projectHubObjectName, resolveHubName, validateHub } from "./sharding";
import {
  INTERNAL_CONTEXT_HEADER,
  INTERNAL_SUBPROTOCOL_HEADER,
  INTERNAL_USER_HEADER,
  LiveError,
  WS_SUBPROTOCOL_AUTH_PREFIX,
  WS_SUBPROTOCOL_PK_PREFIX,
  WS_SUBPROTOCOL_V1,
  type LiveEnv,
  type LiveHubRuntimeContext,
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
  headers.set("cache-control", "no-store");
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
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

export function parseProjectRoute(url: URL, liveDomain?: string): ParsedProjectRoute | null {
  // 1. Path-routed: /v1/projects/:slug/...
  const pathMatch = /^\/v1\/projects\/([^/]+)(\/.*)?$/.exec(url.pathname);
  if (pathMatch) {
    const slug = decodeURIComponent(pathMatch[1]!).trim().toLowerCase();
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

function buildRuntimeContext(project: LiveProjectConfig, hub: string): LiveHubRuntimeContext {
  return {
    projectId: project.id,
    projectSlug: project.slug,
    hub,
    limits: project.limits,
    authConfig: project.authConfig,
    signingSecret: project.signingSecret,
    webhookUrl: project.webhookUrl ?? null,
  };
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

async function readOptionalJsonObject(request: Request): Promise<Record<string, unknown>> {
  const text = await request.text();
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

function getHubStub(env: LiveEnv, project: LiveProjectConfig, hub: string): DurableObjectStub {
  if (!env.LIVE_HUB) {
    throw new LiveError("unavailable", "LIVE_HUB Durable Object binding is not configured.", 503);
  }
  const objectName = projectHubObjectName(project.id, hub);
  const id = env.LIVE_HUB.idFromName(objectName);
  return env.LIVE_HUB.get(id);
}

async function forwardRpc(
  env: LiveEnv,
  project: LiveProjectConfig,
  hub: string,
  method: "GET" | "POST",
  internalPath: string,
  body?: unknown,
): Promise<Response> {
  const stub = getHubStub(env, project, hub);
  const headers = new Headers();
  headers.set(INTERNAL_CONTEXT_HEADER, JSON.stringify(buildRuntimeContext(project, hub)));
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
  "/schema/apply",
  "/manifest",
  "/db/query",
  "/db/mutate",
  "/cdc/ingest",
  "/reactivity/subscribe",
  "/reactivity/unsubscribe",
]);

const GET_SCHEMA_MANIFEST_ROUTES = new Set([
  "/schema",
  "/manifest",
  "/cdc/status",
  "/reactivity/stats",
]);

export async function handleWorkerFetch(
  request: Request,
  env: LiveEnv,
  deps?: WorkerDeps,
): Promise<Response> {
  const url = new URL(request.url);
  const now = deps?.now ?? (() => Date.now());
  const fetchImpl = deps?.fetchImpl ?? fetch;

  // 1. Health check
  if (url.pathname === "/healthz" && request.method === "GET") {
    return jsonWithCors({ ok: true, service: "durango-live", ts: now() }, 200);
  }

  // 2. Internal config cache invalidation
  if (url.pathname === "/v1/internal/cache/invalidate" && request.method === "POST") {
    const secret = env.DURANGO_LIVE_CONTROL_SECRET?.trim();
    if (!secret) {
      return jsonWithCors(
        { error: "unavailable", message: "Control plane secret is not configured." },
        503,
      );
    }
    const provided = extractBearerToken(request);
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
    invalidateProjectConfig(slug);
    return jsonWithCors({ ok: true, invalidated: slug ?? "*" }, 200);
  }

  // 3. Project route parsing (path-routed OR subdomain-routed)
  const route = parseProjectRoute(url, env.LIVE_DOMAIN);
  if (!route) {
    return jsonWithCors({ error: "not_found", message: "Route not found." }, 404);
  }

  let project: LiveProjectConfig | null;
  try {
    project = await getProjectConfig(route.slug, env, { fetchImpl, now });
  } catch (err) {
    if (err instanceof LiveError) {
      return jsonWithCors({ error: err.code, message: err.message }, err.status);
    }
    return jsonWithCors({ error: "unavailable", message: "Failed to load project configuration." }, 503);
  }

  if (!project) {
    return jsonWithCors({ error: "not_found", message: `Project ${JSON.stringify(route.slug)} not found.` }, 404);
  }

  const origin = request.headers.get("origin");
  const corsHeaders = buildCorsHeaders(origin, project.allowedOrigins);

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
          message: `Anonymous sandbox ${JSON.stringify(project.slug)} has expired. Run \`bunx andromedus dev --cloud --new\` for a fresh sandbox or claim a permanent project at https://andromedus.dev.`,
        },
        410,
        corsHeaders,
      );
    }
  }

  // CORS preflight
  if (request.method === "OPTIONS") {
    if (!isOriginAllowed(origin, project.allowedOrigins)) {
      return jsonWithCors({ error: "forbidden", message: "Origin not allowed." }, 403);
    }
    return new Response(null, { status: 204, headers: corsHeaders });
  }

  // Enforce Origin allowlist for browser requests (native clients without Origin pass)
  if (origin && !isOriginAllowed(origin, project.allowedOrigins)) {
    return jsonWithCors({ error: "forbidden", message: "Origin not allowed." }, 403);
  }

  // 4. WebSocket connection endpoint
  if (route.subpath === "/ws" && request.method === "GET") {
    if (request.headers.get("upgrade")?.toLowerCase() !== "websocket") {
      return jsonWithCors(
        { error: "upgrade_required", message: "Connect to /ws with a WebSocket upgrade." },
        426,
        corsHeaders,
        { upgrade: "websocket" },
      );
    }

    const { publishableKey, token, offeredV1Subprotocol } = extractWsCredentials(request, url);

    const hasPublishableKeys = project.apiKeys.some((k) => k.role === "publishable");
    if (hasPublishableKeys || publishableKey) {
      const matchedKey = await verifyApiKey(publishableKey, project.apiKeys, ["publishable"]);
      if (!matchedKey) {
        return jsonWithCors(
          { error: "unauthorized", message: "Missing or invalid publishable key." },
          401,
          corsHeaders,
        );
      }
    }

    let user: LiveUser | null = null;
    let expiresAt: number | null = null;
    if (token) {
      try {
        const verified = await verifyJwt(
          token,
          { authConfig: project.authConfig, signingSecret: project.signingSecret },
          { nowSec: Math.floor(now() / 1000), fetchImpl },
        );
        user = verified.user;
        expiresAt = verified.expiresAt;
      } catch (err) {
        if (err instanceof LiveError) {
          return jsonWithCors({ error: err.code, message: err.message }, err.status, corsHeaders);
        }
        return jsonWithCors({ error: "unauthorized", message: "Invalid authentication token." }, 401, corsHeaders);
      }
    } else if (project.authConfig.mode !== "open" && !project.authConfig.allowAnonymous) {
      return jsonWithCors(
        { error: "unauthorized", message: "Authentication token required for this project." },
        401,
        corsHeaders,
      );
    }

    let resolvedHub: string;
    try {
      resolvedHub = resolveHubName({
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
    forwardHeaders.set(INTERNAL_CONTEXT_HEADER, JSON.stringify(buildRuntimeContext(project, resolvedHub)));
    forwardHeaders.set(INTERNAL_USER_HEADER, JSON.stringify({ user, expiresAt }));
    if (offeredV1Subprotocol) {
      forwardHeaders.set(INTERNAL_SUBPROTOCOL_HEADER, WS_SUBPROTOCOL_V1);
    }

    try {
      const stub = getHubStub(env, project, resolvedHub);
      const forwardUrl = new URL("https://durango-live.internal/__live/ws");
      forwardUrl.search = url.search;
      const res = await stub.fetch(new Request(forwardUrl.toString(), { method: "GET", headers: forwardHeaders }));
      return attachCorsToResponse(res, corsHeaders);
    } catch (err) {
      if (err instanceof LiveError) {
        return jsonWithCors({ error: err.code, message: err.message }, err.status, corsHeaders);
      }
      return jsonWithCors({ error: "unavailable", message: "Failed to route WebSocket to hub." }, 503, corsHeaders);
    }
  }

  // 5. Server HTTP API (requires server or admin API key)
  const serverKey =
    extractBearerToken(request) ||
    request.headers.get("x-andromedus-key")?.trim() ||
    request.headers.get("x-durango-live-key")?.trim() ||
    null;
  const matchedServerKey = await verifyApiKey(serverKey, project.apiKeys, ["server", "admin"]);
  if (!matchedServerKey) {
    return jsonWithCors(
      { error: "unauthorized", message: "Valid server or admin API key required." },
      401,
      corsHeaders,
    );
  }

  try {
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

    // POST /publish
    if (route.subpath === "/publish" && request.method === "POST") {
      const body = await readOptionalJsonObject(request);
      const hub = resolveHubName({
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
      });
      return attachCorsToResponse(res, corsHeaders);
    }

    // POST /invalidate
    if (route.subpath === "/invalidate" && request.method === "POST") {
      const body = await readOptionalJsonObject(request);
      const rawTopics = body.topics ?? (typeof body.topic === "string" ? [body.topic] : undefined);
      if (!Array.isArray(rawTopics) || rawTopics.length === 0) {
        throw new LiveError("invalid", "invalidate requires a non-empty topics array (or topic string).");
      }
      const explicitHub = typeof body.hub === "string" ? body.hub : undefined;
      const explicitShardKey = typeof body.shardKey === "string" ? body.shardKey : undefined;

      if (
        explicitHub ||
        explicitShardKey ||
        project.shardConfig.strategy !== "auto" ||
        project.shardConfig.shardCount <= 1
      ) {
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
        const hub = resolveHubName({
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
      for (const [hub, topics] of byHub.entries()) {
        const res = await forwardRpc(env, project, hub, "POST", "/__live/invalidate", { topics });
        if (!res.ok) {
          return attachCorsToResponse(res, corsHeaders);
        }
        const data = (await res.json()) as { seqs: Record<string, number>; delivered: number };
        Object.assign(mergedSeqs, data.seqs);
        mergedDelivered += data.delivered;
      }
      return jsonWithCors({ seqs: mergedSeqs, delivered: mergedDelivered }, 200, corsHeaders);
    }

    // POST /state/*
    if (POST_STATE_ROUTES.has(route.subpath) && request.method === "POST") {
      const body = await readOptionalJsonObject(request);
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
      const body = await readOptionalJsonObject(request);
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
      const body = await readOptionalJsonObject(request);
      const queueName = typeof body.queue === "string" ? validateQueueName(body.queue) : "";
      if (!queueName) {
        throw new LiveError("invalid", "Queue endpoint requires a valid queue name.");
      }
      let hub: string;
      if (typeof body.hub === "string" && body.hub.trim()) {
        hub = validateHub(body.hub.trim());
      } else if (typeof body.shardKey === "string" && body.shardKey.trim()) {
        hub = resolveHubName({
          shardKey: body.shardKey,
          shardConfig: project.shardConfig,
          maxShards: project.limits.maxShards,
        });
      } else {
        hub = `queue:${queueName}`;
      }
      const res = await forwardRpc(env, project, hub, "POST", `/__live${route.subpath}`, body);
      return attachCorsToResponse(res, corsHeaders);
    }

    // POST /workflows/*
    if (POST_WORKFLOW_ROUTES.has(route.subpath) && request.method === "POST") {
      const body = await readOptionalJsonObject(request);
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
      const hub = `wf:${workflowId}`;
      const res = await forwardRpc(env, project, hub, "POST", `/__live${route.subpath}`, body);
      return attachCorsToResponse(res, corsHeaders);
    }

    // GET /schema, /manifest
    if (GET_SCHEMA_MANIFEST_ROUTES.has(route.subpath) && request.method === "GET") {
      const hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(env, project, hub, "GET", `/__live${route.subpath}`);
      return attachCorsToResponse(res, corsHeaders);
    }

    // POST /schema/apply, /manifest, /db/query, /db/mutate
    if (POST_DB_SCHEMA_MANIFEST_ROUTES.has(route.subpath) && request.method === "POST") {
      const body = await readOptionalJsonObject(request);
      const hub = resolveHubName({
        hub: typeof body.hub === "string" ? body.hub : undefined,
        shardKey: typeof body.shardKey === "string" ? body.shardKey : undefined,
        shardConfig: project.shardConfig,
        maxShards: project.limits.maxShards,
      });
      const res = await forwardRpc(env, project, hub, "POST", `/__live${route.subpath}`, body);
      return attachCorsToResponse(res, corsHeaders);
    }

    return jsonWithCors({ error: "not_found", message: "Unknown Durango Live API route." }, 404, corsHeaders);
  } catch (err) {
    if (err instanceof LiveError) {
      return jsonWithCors({ error: err.code, message: err.message }, err.status, corsHeaders);
    }
    const message = err instanceof Error ? err.message : "Internal Durango Live error.";
    return jsonWithCors({ error: "invalid", message }, 400, corsHeaders);
  }
}
