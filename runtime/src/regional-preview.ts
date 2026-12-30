import { validRoute } from "./registered-policy";
import { singleHubPreview } from "./preview-access";
import { projectHubObjectName } from "./sharding";
import type { LiveEnv, LiveProjectConfig } from "./types";

// The regional Cache API holds only a routing hint. The trusted hub is the
// sole source of a reusable check, even after a stale hint or a slug reuse.
const DIRECTORY = "preview-hubs-v1";
const advertised = new WeakSet<LiveProjectConfig>();

// Outside tenant file prefixes. A stale or forged ID can only send the
// router to a hub that must independently attest both the ID and slug.
export function routeKey(slug: string) {
  return "routing/v1/" + encodeURIComponent(slug);
}

function key(env: LiveEnv, slug: string) {
  return new URL("/.well-known/preview-hub/" + encodeURIComponent(slug), env.DURANGO_CONTROL_PLANE_URL);
}

export function advertisePreview(env: LiveEnv, project: LiveProjectConfig, ctx?: ExecutionContext) {
  if (!ctx || !env.DURANGO_CONTROL_PLANE_URL || (!project.registeredRoute && !project.slug.startsWith("dev-")) || advertised.has(project) || project.unmetered) return;
  advertised.add(project);
  ctx.waitUntil((async () => {
    const directory = await caches.open(DIRECTORY);
    await directory.put(key(env, project.slug), new Response(project.id, {
      headers: { "cache-control": project.localPreview || project.registeredRoute ? "max-age=259200" : "max-age=60" },
    }));
  })().catch(() => {}));
}

export async function regionalPreview(env: LiveEnv, slug: string, now: () => number) {
  if (!env.DURANGO_CONTROL_PLANE_URL) return null;
  try {
    let id: string | undefined;
    try {
      const directory = await caches.open(DIRECTORY);
      id = await (await directory.match(key(env, slug)))?.text();
    } catch { /* R2 is independent of the regional Cache API. */ }
    const durable = !id;
    if (!id && env.STORAGE_BUCKET) {
      const record = await env.STORAGE_BUCKET.get(routeKey(slug));
      if (record && record.size <= 128) id = await record.text();
    }
    if (!id) return null;
    const ns = env.LIVE_HUB;
    const hub = ns.get(ns.idFromName(projectHubObjectName(id, "global"))) as DurableObjectStub & {
      previewConfigRpc(slug: string, withSource: true): Promise<
        { project: LiveProjectConfig; refreshed: boolean } | LiveProjectConfig | null
      >;
    };
    const result = await hub.previewConfigRpc(slug, true);
    if (!result) return null;
    // A hub on the previous revision ignores the flag.
    const route = "project" in result ? result : { project: result, refreshed: false };
    const { project } = route;
    if (project.slug !== slug || project.id !== id || project.unmetered) return null;
    if (!validRoute(project, now()) &&
        (!singleHubPreview(project) || !(Date.parse(project.expiresAt!) > now()))) return null;
    return { ...route, durable };
  } catch {
    // Includes older hubs during rolling upgrades and self-hosts without Cache API.
    return null;
  }
}
