import { scopedSockets } from "./realtime-sockets";
import { handleWorkerFetch } from "./router";
import { DurangoLiveHub as Hub } from "./hub-do";
import { decodeWsFrame, type StandaloneSocketAttachment } from "./hub-core";
import { getProjectConfig } from "./config-store";
import { projectHubObjectName, resolveHubName } from "./sharding";
import { verifyApiKey, verifyJwt } from "./auth";
import {
  INTERNAL_CONTEXT_HEADER,
  LiveError,
  INTERNAL_USER_HEADER,
  WS_SUBPROTOCOL_AUTH_PREFIX,
  type LiveEnv,
  type LiveProjectConfig,
  type LiveUser,
} from "./types";

export interface ScopedRealtimeOptions {
  /** Static project slug. Storage is keyed by its immutable project id. */
  project: string;
  /** Exact signed topic root used for tenant placement, e.g. team:123. */
  tenantPrefix?: string;
  /** Optional signed placement claim for dedicated presence connections.
   * Co-locates participants without adding any topic permissions. Use with
   * non-tenant topics whose server events fan out to all shards. */
  presenceShardClaim?: string;
  /** Set to one for a single global hub. */
  shards?: number;
}

const denied = () => Response.json({ error: "unauthorized" }, { status: 401 });
const MAX_REALTIME_SHARDS = 64;

export function parseShardCount(raw?: string): number {
  if (typeof raw !== "string") return 1;
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return 1;
  const parsed = Number(trimmed);
  if (!Number.isSafeInteger(parsed) || parsed < 1) return 1;
  return Math.min(MAX_REALTIME_SHARDS, parsed);
}

export function allShardHubs(shards: number): string[] {
  if (shards <= 1) return ["global"];
  return Array.from({ length: shards }, (_, idx) => `shard-${idx}`);
}

export function tenantRootForUser(user: LiveUser, prefix = "org", presenceShardClaim?: string): string {
  const placement = presenceShardClaim && user.claims?.[presenceShardClaim];
  if (typeof placement === "string" && /^[a-zA-Z0-9_.-]{1,128}$/.test(placement)) {
    return "presence:" + placement;
  }
  const topics = Array.isArray(user.claims?.topics) ? user.claims.topics : [];
  const orgRoot = topics.find((t): t is string => typeof t === "string" && t.startsWith(prefix + ":") && /^[^:]+:[^:]+$/.test(t));
  if (orgRoot) return orgRoot;
  return `user:${user.id}`;
}

export function topicTenantRoot(topic: string, prefix = "org"): string | null {
  const match = /^([^:]+):([^:]+)(?::|$)/.exec(topic);
  return match && (match[1] === prefix || match[1] === "user") ? `${match[1]}:${match[2]}` : null;
}

export function shardForTenantRoot(root: string, shards: number): string {
  if (shards <= 1) return "global";
  return resolveHubName({ shardKey: root, maxShards: shards });
}

function extractBearerKey(request: Request): string | undefined {
  return request.headers.get("authorization")?.match(/^Bearer (\S+)$/)?.[1]
    ?? request.headers.get("x-andromedus-key")?.trim()
    ?? request.headers.get("x-durango-live-key")?.trim()
    ?? undefined;
}

function extractWsToken(request: Request, url: URL): string | null {
  let token = url.searchParams.get("token")?.trim()
    || request.headers.get("authorization")?.match(/^Bearer\s+(.+)$/i)?.[1]?.trim()
    || null;
  const protoHeader = request.headers.get("sec-websocket-protocol");
  if (protoHeader && !token) {
    for (const raw of protoHeader.split(",")) {
      const proto = raw.trim();
      if (proto.startsWith(WS_SUBPROTOCOL_AUTH_PREFIX)) {
        const value = proto.slice(WS_SUBPROTOCOL_AUTH_PREFIX.length).trim();
        if (value) {
          token = value;
          break;
        }
      }
    }
  }
  return token;
}

function cloneJsonPost(request: Request, body: Record<string, unknown>): Request {
  const headers = new Headers(request.headers);
  headers.delete("content-length");
  headers.set("content-type", "application/json");
  return new Request(request.url, {
    method: "POST",
    headers,
    body: JSON.stringify(body),
  });
}

async function handleShardedServerPost(
  request: Request,
  env: LiveEnv,
  ctx: ExecutionContext,
  config: LiveProjectConfig,
  shards: number,
  path: string,
  prefix: string,
): Promise<Response> {
  const key = extractBearerKey(request);
  if (request.method !== "POST" || !await verifyApiKey(key, config.apiKeys, ["server", "admin"])) {
    return handleWorkerFetch(request, env, undefined, ctx);
  }
  const rawText = await request.text();
  let parsed: unknown;
  try {
    parsed = rawText.trim() ? JSON.parse(rawText) : {};
  } catch {
    return handleWorkerFetch(
      new Request(request.url, { method: "POST", headers: request.headers, body: rawText }),
      env,
      undefined,
      ctx,
    );
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    return handleWorkerFetch(
      new Request(request.url, { method: "POST", headers: request.headers, body: rawText }),
      env,
      undefined,
      ctx,
    );
  }
  const body = parsed as Record<string, unknown>;
  const hubs = allShardHubs(shards);

  if (path.endsWith("/invalidate")) {
    const rawTopics = body.topics ?? (typeof body.topic === "string" ? [body.topic] : undefined);
    if (!Array.isArray(rawTopics) || rawTopics.length === 0 || !rawTopics.every(t => typeof t === "string")) {
      return handleWorkerFetch(cloneJsonPost(request, body), env, undefined, ctx);
    }
    const byHub = new Map<string, string[]>();
    for (const topic of rawTopics) {
      const root = topicTenantRoot(topic, prefix);
      const targets = root ? [shardForTenantRoot(root, shards)] : hubs;
      for (const hub of targets) {
        const list = byHub.get(hub) ?? [];
        list.push(topic);
        byHub.set(hub, list);
      }
    }
    const responses = await Promise.all(
      [...byHub.entries()].map(([hub, topics]) =>
        handleWorkerFetch(cloneJsonPost(request, { topics, hub }), env, undefined, ctx),
      ),
    );
    const mergedSeqs: Record<string, number> = Object.create(null);
    let totalDelivered = 0;
    // Replay cursors are local to a hub. The aggregate maximum only acknowledges
    // publication. A caller correlating a socket event can request exact receipts.
    const receipts: Record<string, Record<string, number>> | undefined =
      body.includeHubSequences === true ? Object.create(null) : undefined;
    const destinations = [...byHub.keys()];
    for (const [i, res] of responses.entries()) {
      if (!res.ok) return res;
      const data = await res.json() as { seqs?: Record<string, number>; delivered?: number };
      if (receipts) receipts[destinations[i]!] = data.seqs ?? {};
      for (const [topic, seq] of Object.entries(data.seqs ?? {})) {
        if (typeof seq === "number") {
          mergedSeqs[topic] = Math.max(mergedSeqs[topic] ?? 0, seq);
        }
      }
      if (typeof data.delivered === "number") totalDelivered += data.delivered;
    }
    return Response.json({ seqs: mergedSeqs, delivered: totalDelivered, hubSequences: receipts }, {
      status: 200,
      headers: { "cache-control": "no-store" },
    });
  }

  if (path.endsWith("/publish")) {
    if (typeof body.topic !== "string" || !body.topic.trim()) {
      return handleWorkerFetch(cloneJsonPost(request, body), env, undefined, ctx);
    }
    const root = topicTenantRoot(body.topic, prefix);
    const targets = root ? [shardForTenantRoot(root, shards)] : hubs;
    const { shardKey: _ignoredShardKey, ...cleanBody } = body;
    void _ignoredShardKey;
    const responses = await Promise.all(
      targets.map(hub => handleWorkerFetch(cloneJsonPost(request, { ...cleanBody, hub }), env, undefined, ctx)),
    );
    if (responses.length === 1) return responses[0]!;
    let maxSeq = 0;
    let totalDelivered = 0;
    for (const res of responses) {
      if (!res.ok) return res;
      const data = await res.json() as { seq?: number; delivered?: number };
      if (typeof data.seq === "number") maxSeq = Math.max(maxSeq, data.seq);
      if (typeof data.delivered === "number") totalDelivered += data.delivered;
    }
    return Response.json({ seq: maxSeq, delivered: totalDelivered }, {
      status: 200,
      headers: { "cache-control": "no-store" },
    });
  }

  if (path.endsWith("/publish/batch")) {
    const rawItems = body.items;
    if (!Array.isArray(rawItems) || rawItems.length === 0) {
      return handleWorkerFetch(cloneJsonPost(request, body), env, undefined, ctx);
    }
    type IndexedItem = { index: number; item: Record<string, unknown> };
    const byHub = new Map<string, IndexedItem[]>();
    for (let i = 0; i < rawItems.length; i += 1) {
      const raw = rawItems[i];
      if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
        return handleWorkerFetch(cloneJsonPost(request, body), env, undefined, ctx);
      }
      const rec = raw as Record<string, unknown>;
      if (typeof rec.topic !== "string" || !rec.topic.trim()) {
        return handleWorkerFetch(cloneJsonPost(request, body), env, undefined, ctx);
      }
      const { hub: _ignoredHub, shardKey: _ignoredShardKey, ...cleanItem } = rec;
      void _ignoredHub;
      void _ignoredShardKey;
      const root = topicTenantRoot(rec.topic, prefix);
      const targets = root ? [shardForTenantRoot(root, shards)] : hubs;
      for (const hub of targets) {
        const list = byHub.get(hub) ?? [];
        list.push({ index: i, item: cleanItem });
        byHub.set(hub, list);
      }
    }
    const entries = [...byHub.entries()];
    const responses = await Promise.all(
      entries.map(([hub, list]) =>
        handleWorkerFetch(
          cloneJsonPost(request, {
            items: list.map(entry => entry.item),
            ...(body.ephemeral === true ? { ephemeral: true } : {}),
            hub,
          }),
          env,
          undefined,
          ctx,
        ),
      ),
    );
    const mergedResults = Array.from({ length: rawItems.length }, () => ({ seq: 0, delivered: 0 }));
    let totalDelivered = 0;
    for (let idx = 0; idx < responses.length; idx += 1) {
      const res = responses[idx]!;
      if (!res.ok) return res;
      const data = await res.json() as { results?: Array<{ seq: number; delivered: number }>; delivered?: number };
      const list = entries[idx]![1];
      for (let j = 0; j < list.length; j += 1) {
        const target = mergedResults[list[j]!.index]!;
        const out = data.results?.[j];
        if (out) {
          target.seq = Math.max(target.seq, out.seq);
          target.delivered += out.delivered;
        }
      }
      if (typeof data.delivered === "number") totalDelivered += data.delivered;
    }
    return Response.json({ results: mergedResults, delivered: totalDelivered }, {
      status: 200,
      headers: { "cache-control": "no-store" },
    });
  }

  return handleWorkerFetch(cloneJsonPost(request, body), env, undefined, ctx);
}

/** Realtime-only entrypoint. Bind LIVE_HUB to ScopedRealtimeHub. */
export function createScopedRealtimeWorker({ project, tenantPrefix = "org", presenceShardClaim, shards = 1 }: ScopedRealtimeOptions) {
  if (!/^[a-z0-9][a-z0-9-]{0,127}$/.test(project) ||
      !/^[a-zA-Z][a-zA-Z0-9_-]{0,63}$/.test(tenantPrefix) || tenantPrefix === "user") {
    throw new Error("Invalid project or tenant prefix");
  }
  if (!Number.isSafeInteger(shards) || shards < 1 || shards > MAX_REALTIME_SHARDS) {
    throw new Error("Shard count must be between 1 and 64");
  }
  const configuredShards = shards;
  const projectRoute = new RegExp("^/v1/projects/" + project + "/(ws|publish|publish/batch|invalidate|scope)$");
  async function fetch(request: Request, env: LiveEnv, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    const path = url.pathname;
    if (path === "/healthz") {
      const config = env.DURANGO_LIVE_STATIC_PROJECTS_JSON && await getProjectConfig(project, env);
      const ok = Boolean(config && config.slug === project && config.status === "active" && env.LIVE_HUB);
      return Response.json({ ok }, { status: ok ? 200 : 503 });
    }
    if (!env.DURANGO_LIVE_STATIC_PROJECTS_JSON ||
        !projectRoute.test(path)) {
      return new Response("Not found", { status: 404 });
    }
    if (path.endsWith("/scope")) {
      const config = await getProjectConfig(project, env);
      const key = request.headers.get("authorization")?.match(/^Bearer (\S+)$/)?.[1];
      if (request.method !== "POST" || !config || config.slug !== project || config.status !== "active" ||
          !await verifyApiKey(key, config.apiKeys, ["server"]) || !env.LIVE_HUB) return denied();
      const shards = Math.min(configuredShards, config.limits.maxShards);
      if (shards <= 1) {
        const id = env.LIVE_HUB.idFromName(projectHubObjectName(config.id, "global"));
        return env.LIVE_HUB.get(id).fetch("https://internal/scope", { method: "POST", body: request.body });
      }
      const bodyText = await request.text();
      const hubs = allShardHubs(shards);
      const outcomes = await Promise.all(
        hubs.map(async hub => {
          try {
            const id = env.LIVE_HUB.idFromName(projectHubObjectName(config.id, hub));
            const res = await env.LIVE_HUB.get(id).fetch("https://internal/scope", {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: bodyText,
            });
            const data = res.ok ? await res.json().catch(() => null) as { applied?: boolean } | null : null;
            return { ok: res.ok && data?.applied === true, status: res.status };
          } catch {
            return { ok: false, status: 503 };
          }
        }),
      );
      if (outcomes.every(o => o.ok)) return Response.json({ applied: true });
      if (outcomes.some(o => o.status === 401)) return denied();
      return Response.json({ error: "scope_unavailable", applied: false }, { status: 503 });
    }
    if (path.endsWith("/ws")) {
      if (["hub", "shardKey", "topic"].some(k => url.searchParams.has(k))) return denied();
      if (configuredShards > 1 && request.method === "GET" &&
          request.headers.get("upgrade")?.toLowerCase() === "websocket") {
        const config = await getProjectConfig(project, env);
        const token = extractWsToken(request, url);
        if (config && config.slug === project && config.status === "active" && token) {
          const shards = Math.min(configuredShards, config.limits.maxShards);
          if (shards > 1) {
            try {
              const verified = await verifyJwt(
                token,
                {
                  projectId: config.id,
                  authConfig: config.authConfig,
                  signingSecret: config.signingSecret,
                  protectedApp: config.protectedApp,
                  managedSigningSecret: config.managedSigningSecret,
                },
                { nowSec: Math.floor(Date.now() / 1000) },
              );
              const shard = shardForTenantRoot(tenantRootForUser(verified.user, tenantPrefix, presenceShardClaim), shards);
              const shardedUrl = new URL(request.url);
              shardedUrl.searchParams.set("hub", shard);
              const shardedReq = new Request(shardedUrl.toString(), {
                method: request.method,
                headers: request.headers,
              });
              return handleWorkerFetch(shardedReq, env, undefined, ctx);
            } catch {
              // Let handleWorkerFetch return its canonical 401 + CORS error.
            }
          }
        }
      }
      return handleWorkerFetch(request, env, undefined, ctx);
    }
    if (configuredShards > 1) {
      const config = await getProjectConfig(project, env);
      if (config && config.slug === project && config.status === "active") {
        const shards = Math.min(configuredShards, config.limits.maxShards);
        if (shards > 1) {
          return handleShardedServerPost(request, env, ctx, config, shards, path, tenantPrefix);
        }
      }
    }
    return handleWorkerFetch(request, env, undefined, ctx);
  }
  return { fetch };
}

// A registered JWT id is a single, non-reusable scope generation. The issuer
// registers under PG share locks. Writers invalidate under the conflicting
// write locks before commit. A rollback can cause a harmless extra reconnect.
// No user data, token, event body or session credential is stored here.
export class ScopedRealtimeHub extends Hub {
  private readonly peers: ReturnType<typeof scopedSockets>;
  private readonly scopeExpiry = new Map<string, number>();
  private readonly socketsByJti = new Map<string, Set<WebSocket>>();

  constructor(ctx: DurableObjectState, env: LiveEnv) {
    super(ctx, env);
    this.peers = scopedSockets(ctx);
    const sql = ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS rt_scope (jti TEXT, binding TEXT, expiry INTEGER, PRIMARY KEY(jti,binding))");
    sql.exec("CREATE INDEX IF NOT EXISTS rt_binding ON rt_scope(binding)");
    sql.exec("CREATE INDEX IF NOT EXISTS rt_expiry ON rt_scope(expiry)");
    const now = Date.now();
    sql.exec("DELETE FROM rt_scope WHERE expiry<=?", now);
    for (const row of sql.exec<{ jti: string; expiry: number }>(
      "SELECT jti, MAX(expiry) AS expiry FROM rt_scope WHERE expiry>? GROUP BY jti",
      now,
    )) {
      this.scopeExpiry.set(row.jti, row.expiry);
    }
    // A previous deployment may have left hibernating, unregistered sockets.
    // Rebuild the jti -> socket index in the same pass.
    for (const ws of ctx.getWebSockets()) {
      const att = this.peers.attachment<StandaloneSocketAttachment>(ws);
      if (!att || !this.valid(att.user)) {
        this.peers.retire(ws);
      } else {
        this.trackSocket(ws, att.user?.claims?.jti);
      }
    }
  }

  private trackSocket(ws: WebSocket, jti: unknown) {
    if (typeof jti !== "string" || !jti) return;
    let set = this.socketsByJti.get(jti);
    if (!set) this.socketsByJti.set(jti, (set = new Set()));
    set.add(ws);
  }

  private untrackSocket(ws: WebSocket, jti: unknown) {
    if (typeof jti !== "string" || !jti) return;
    const set = this.socketsByJti.get(jti);
    if (!set) return;
    set.delete(ws);
    if (set.size === 0) this.socketsByJti.delete(jti);
  }

  private valid(user?: LiveUser | null) {
    const id = user?.claims?.jti;
    if (typeof id !== "string" || id.length === 0) return false;
    const expiry = this.scopeExpiry.get(id);
    if (expiry === undefined) return false;
    if (expiry <= Date.now()) {
      this.scopeExpiry.delete(id);
      return false;
    }
    return true;
  }

  private retireJtis(jtis: Iterable<string>) {
    for (const jti of jtis) {
      this.scopeExpiry.delete(jti);
      const set = this.socketsByJti.get(jti);
      if (!set) continue;
      this.socketsByJti.delete(jti);
      for (const ws of set) {
        this.stopDelivery(ws);
        this.peers.retire(ws);
      }
    }
  }

  private control(body: unknown): {
    response: Response;
    registered?: { jti: string; expiry: number };
    retiredJtis?: Set<string>;
  } {
    if (!body || typeof body !== "object" || Array.isArray(body)) {
      return { response: Response.json({ error: "invalid" }, { status: 400 }) };
    }
    const { action, bindings, jti, expiry } = body as {
      action?: unknown;
      bindings?: unknown;
      jti?: unknown;
      expiry?: unknown;
    };
    if (!Array.isArray(bindings) || !bindings.length || bindings.length > 100 ||
        !bindings.every((key): key is string => typeof key === "string" && /^[a-f0-9]{64}$/.test(key))) {
      return { response: denied() };
    }
    const uniqueBindings = [...new Set(bindings)];
    const now = Date.now();
    const retiredJtis = new Set<string>();
    for (const row of this.execMeasured<{ jti: string }>(
      "DELETE FROM rt_scope WHERE expiry<=? RETURNING jti",
      now,
    )) {
      retiredJtis.add(row.jti);
    }
    if (action === "register" && typeof jti === "string" && jti.length > 0 && jti.length <= 256 && typeof expiry === "number" && Number.isSafeInteger(expiry) &&
        expiry > now && expiry <= now + 930000) {
      // A jti is single-use and non-reusable; reject re-registration cleanly.
      const existing = this.execMeasured("SELECT 1 FROM rt_scope WHERE jti=? LIMIT 1", jti);
      if (existing.length > 0) {
        return { response: denied(), retiredJtis };
      }
      for (const key of uniqueBindings) {
        this.execMeasured("INSERT INTO rt_scope VALUES (?,?,?)", jti, key, expiry);
      }
      return {
        response: Response.json({ applied: true }),
        registered: { jti, expiry },
        retiredJtis,
      };
    } else if (action === "revoke") {
      for (const key of uniqueBindings) {
        const rows = this.execMeasured<{ jti: string }>(
          "DELETE FROM rt_scope WHERE jti IN (SELECT jti FROM rt_scope WHERE binding=?) RETURNING jti",
          key,
        );
        for (const row of rows) retiredJtis.add(row.jti);
      }
      return { response: Response.json({ applied: true }), retiredJtis };
    }
    return { response: denied(), retiredJtis };
  }

  override async fetch(request: Request): Promise<Response> {
    const path = new URL(request.url).pathname;
    if (path === "/ring") {
      const count = request.method === "POST" ? (await request.json<{ count: number }>()).count : 1;
      return new Response(String(this.recordRing(count)));
    }
    if (path === "/__live/purge" || path === "/__live/disconnect") {
      const result = await super.fetch(request);
      if (result.ok) {
        this.retireJtis(this.scopeExpiry.keys());
        if (path === "/__live/disconnect") this.ctx.storage.sql.exec("DELETE FROM rt_scope");
      }
      return result;
    }
    if (path === "/scope") {
      let body: unknown;
      try {
        body = await request.json();
      } catch {
        return Response.json({ error: "invalid" }, { status: 400 });
      }
      const raw = request.headers.get(INTERNAL_CONTEXT_HEADER);
      if (!raw) return this.updateGrants(body); // dedicated, unmetered Worker
      const context = JSON.parse(raw);
      const { count, action } = body as { count: number; action: string };
      try {
        // Permit revocation even when the payer is out of budget.
        return await this.measured(context, { requests: 1, hubRequests: 1 }, action === "register" ? 1 : 0,
          async () => this.updateGrants(body, count), action === "revoke");
      } catch (err) {
        if (err instanceof LiveError) return Response.json({ error: err.code }, { status: err.status });
        throw err;
      }
    }
    if (path !== "/__live/ws") return super.fetch(request);
    return this.acceptScoped(request);
  }

  private recordRing(count: number) {
    const kv = this.ctx.storage.kv;
    const prior = Number(kv.get("scopeCount") ?? 1);
    if (count > prior) kv.put("scopeCount", count);
    return Math.max(count, prior);
  }

  private updateGrants(body: unknown, count?: number) {
    const outcome = this.ctx.storage.transactionSync(() => this.control(body));
    if (outcome.retiredJtis?.size) this.retireJtis(outcome.retiredJtis);
    if (outcome.registered) this.scopeExpiry.set(outcome.registered.jti, outcome.registered.expiry);
    if (count && outcome.response.ok) {
      return Response.json({ applied: true, highWater: this.recordRing(count) });
    }
    return outcome.response;
  }

  private acceptScoped(request: Request) {
    // Reject unregistered connections before admission and billing.
    try {
      const { user, expiresAt } = JSON.parse(request.headers.get(INTERNAL_USER_HEADER) ?? "{}") as
        { user?: LiveUser | null; expiresAt?: number };
      if (!this.valid(user) || (this.env.LIVE_SCOPED_HUB && (!expiresAt ||
          expiresAt > (this.scopeExpiry.get(String(user?.claims?.jti)) ?? 0)))) return denied();
    } catch {
      return denied();
    }
    return super.fetch(request);
  }

  protected override authorizeSocket(ws: WebSocket, att: StandaloneSocketAttachment) {
    // A revoke can run during asynchronous admission. Recheck and index the
    // exact new socket without scanning all peers or blocking other requests.
    if (!this.valid(att.user)) throw new LiveError("unauthorized", "Grant expired.");
    this.trackSocket(ws, att.user?.claims?.jti);
  }

  override async webSocketMessage(ws: WebSocket, raw: string | ArrayBuffer) {
    const att = this.peers.attachment<StandaloneSocketAttachment>(ws);
    if (!att || !this.valid(att.user)) {
      this.untrackSocket(ws, att?.user?.claims?.jti);
      return this.peers.retire(ws);
    }
    const frame = decodeWsFrame(raw, 65536);
    if (!frame.ok || frame.kind === "stream") return ws.close(1008, "Invalid frame");
    if (frame.kind === "json") {
      const msg = frame.msg;
      // In-band auth and arbitrary RPCs bypass the connection scope. Renew by reconnecting.
      if (msg.type !== "ping" && msg.type !== "subscribe" && msg.type !== "unsubscribe" && msg.type !== "presence")
        return ws.close(1008, "Unsupported frame");
      const exact = att.user?.claims?.topics;
      if (msg.type !== "ping" && !(Array.isArray(exact) && exact.includes(msg.topic))) {
        ws.send(JSON.stringify({ type: "error", code: "forbidden", topic: msg.topic }));
        return;
      }
    }
    await this.dispatchWebSocketMessage(ws, raw, frame);
  }

  override async webSocketClose(ws: WebSocket, code = 1006, reason = ""): Promise<void> {
    const att = this.peers.attachment<StandaloneSocketAttachment>(ws);
    this.untrackSocket(ws, att?.user?.claims?.jti);
    try {
      await super.webSocketClose(ws, code, reason);
    } finally {
      this.peers.forget(ws);
    }
  }
}
