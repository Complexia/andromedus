import { buildRuntimeContext } from "./config-store";
import { validateTopic } from "./hub-core";
import { fnv1a32, projectHubObjectName } from "./sharding";
import { INTERNAL_CONTEXT_HEADER, LiveError, type LiveEnv, type LiveProjectConfig, type LiveUser } from "./types";

const MAX_SCOPED_SHARDS = 64;

export function scopedCount(project: LiveProjectConfig) {
  return Math.min(MAX_SCOPED_SHARDS, project.limits.maxShards, project.shardConfig.shardCount);
}

// One signed tenant per socket. A project may use any application namespace,
// e.g. org:42 or team:blue. The root and all descendants use the same shard.
function tenant(topic: unknown) {
  if (typeof topic !== "string") throw new LiveError("invalid", "Expected a topic.");
  const match = /^([A-Za-z][A-Za-z0-9_-]*:[A-Za-z0-9_.-]+)(?::|$)/.exec(validateTopic(topic));
  if (!match) throw new LiveError("invalid", "Use a tenant topic such as team:blue:notes.");
  return match[1]!;
}

export function scopedHub(project: LiveProjectConfig, topic: unknown) {
  return "scoped-" + (fnv1a32(tenant(topic)) % scopedCount(project));
}

export function scopedTopics(topics: unknown) {
  if (!Array.isArray(topics) || !topics.length || topics.length > 200)
    throw new LiveError("invalid", "Provide signed exact topics for one tenant.");
  const root = tenant(topics[0]);
  if (!topics.every(topic => tenant(topic) === root))
    throw new LiveError("invalid", "All topics on a scoped socket must share one tenant.");
  return root;
}

export function socketHub(project: LiveProjectConfig, user: LiveUser | null, expiry: number | null, now: number) {
  const claims = user?.claims;
  if (!claims || typeof claims.jti !== "string" || !claims.jti || claims.jti.length > 256 ||
      !expiry || expiry <= now || expiry > now + 930_000 || claims.topicPrefixes !== undefined)
    throw new LiveError("unauthorized", "A short-lived token with exact topics and a grant ID is required.");
  return scopedHub(project, scopedTopics(claims.topics));
}

type Send = (hub: string, path: string, body: unknown) => Promise<Response>;

// Register while the application holds its authorization locks. Shard zero
// remembers the largest ring used, so a resize cannot strand an old grant.
export async function applyGrant(project: LiveProjectConfig, body: Record<string, unknown>, send: Send) {
  const { action, bindings, jti, expiry } = body;
  if ((action !== "register" && action !== "revoke") || !Array.isArray(bindings) ||
      !bindings.length || bindings.length > 100 ||
      !bindings.every(k => typeof k === "string" && /^[a-f0-9]{64}$/.test(k)))
    throw new LiveError("invalid", "Expected a grant operation and 1 to 100 binding hashes.");
  const count = scopedCount(project);
  async function apply(index: number) {
    const res = await send("scoped-" + index, "/scope", { action, bindings, jti, expiry, count });
    if (!res.ok) throw new LiveError("unavailable", "Grant operation was not applied.", res.status);
    const ack = await res.json() as { applied?: boolean; highWater?: number };
    if (ack?.applied !== true) throw new LiveError("unavailable", "Missing grant acknowledgment.", 503);
    return ack.highWater;
  }
  const recorded = await apply(0);
  if (!recorded || !Number.isInteger(recorded) || recorded > MAX_SCOPED_SHARDS || recorded < count)
    throw new LiveError("unavailable", "Invalid grant acknowledgment.", 503);
  knownRings.add(project);
  const end = action === "revoke" ? recorded : count;
  for (let i = 1; i < end; i += 16) {
    await Promise.all(Array.from({ length: Math.min(end - i, 16) }, (_, j) => apply(i + j)));
  }
  return { applied: true };
}

// A publish can create replay history before any grant exists. Record a
// multi-shard ring at most once per cached project config per isolate.
const knownRings = new WeakSet<LiveProjectConfig>();
export async function rememberRing(project: LiveProjectConfig, send: Send) {
  if (knownRings.has(project) || scopedCount(project) === 1) return;
  const res = await send("scoped-0", "/ring", { count: scopedCount(project) });
  if (!res.ok) throw new LiveError("unavailable", "Failed to record scoped shards.", 503);
  knownRings.add(project);
}

// Keep the directory until every other shard acknowledges deletion.
export async function closeScopedHubs(env: LiveEnv, projectId: string,
  disconnect?: { reason: string; suspend: boolean; current: LiveProjectConfig | null }) {
  const ns = env.LIVE_SCOPED_HUB;
  if (!ns) return 0;
  const stub = (i: number) => ns.get(ns.idFromName(projectHubObjectName(projectId, "scoped-" + i)));
  const unavailable = () => new LiveError("unavailable", "Scoped hub cleanup failed.", 503);
  const res = await stub(0).fetch("https://internal/ring");
  if (!res.ok) throw unavailable();
  const count = Number(await res.text());
  if (!Number.isInteger(count) || count < 1 || count > MAX_SCOPED_SHARDS) throw unavailable();
  let closed = 0;
  async function close(i: number) {
    const headers = new Headers({ "content-type": "application/json" });
    if (disconnect?.current) {
      headers.set(INTERNAL_CONTEXT_HEADER, JSON.stringify(buildRuntimeContext(disconnect.current, "scoped-" + i)));
    }
    const res = await stub(i).fetch("https://internal/__live/" + (disconnect ? "disconnect" : "purge"), {
      method: "POST", headers,
      body: JSON.stringify(disconnect ? { reason: disconnect.reason, suspend: disconnect.suspend } : {}),
    });
    if (!res.ok) throw unavailable();
    const result = await res.json() as { closedSockets: number; ok?: boolean; purged?: boolean };
    if (!(disconnect ? result.ok : result.purged) || !Number.isSafeInteger(result.closedSockets)) throw unavailable();
    closed += result.closedSockets;
  }
  let failed = false;
  for (let i = 1; i < count; i += 16) {
    const results = await Promise.allSettled(Array.from({ length: Math.min(count - i, 16) }, (_, j) => close(i + j)));
    if (results.some(r => r.status === "rejected")) failed = true;
  }
  if (disconnect || !failed) await close(0);
  if (failed) throw unavailable();
  return closed;
}
