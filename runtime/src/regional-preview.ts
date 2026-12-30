import { singleHubPreview } from "./preview-access";
import { projectHubObjectName } from "./sharding";
import type { LiveEnv, LiveProjectConfig } from "./types";

// The regional Cache API holds only a routing hint. The trusted hub is the
// sole source of a reusable check, even after a stale hint or a slug reuse.
const DIRECTORY = "preview-hubs-v1";
const advertised = new WeakSet<LiveProjectConfig>();

function key(env: LiveEnv, slug: string) {
  return new URL("/.well-known/preview-hub/" + encodeURIComponent(slug), env.DURANGO_CONTROL_PLANE_URL);
}

export function advertisePreview(env: LiveEnv, project: LiveProjectConfig, ctx?: ExecutionContext) {
  if (!ctx || !env.DURANGO_CONTROL_PLANE_URL || !project.slug.startsWith("dev-") || advertised.has(project) || project.unmetered) return;
  advertised.add(project);
  ctx.waitUntil((async () => {
    const directory = await caches.open(DIRECTORY);
    await directory.put(key(env, project.slug), new Response(project.id, {
      headers: { "cache-control": "max-age=60" },
    }));
  })().catch(() => {}));
}

export async function regionalPreview(env: LiveEnv, slug: string, now: () => number) {
  if (!env.DURANGO_CONTROL_PLANE_URL) return null;
  try {
    const directory = await caches.open(DIRECTORY);
    const entry = await directory.match(key(env, slug));
    if (!entry) return null;
    const id = await entry.text();
    const ns = env.LIVE_HUB;
    const hub = ns.get(ns.idFromName(projectHubObjectName(id, "global"))) as DurableObjectStub & {
      previewConfigRpc(slug: string): Promise<LiveProjectConfig | null>;
    };
    const project = await hub.previewConfigRpc(slug);
    if (!project || project.slug !== slug || project.id !== id || !singleHubPreview(project) ||
        project.unmetered || !(Date.parse(project.expiresAt!) > now())) return null;
    return project;
  } catch {
    // Includes older hubs during rolling upgrades and self-hosts without Cache API.
    return null;
  }
}
