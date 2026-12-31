import { localPreview } from "./preview-access";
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
  if (!ctx || !env.DURANGO_CONTROL_PLANE_URL || !localPreview(project) ||
      !project.slug.startsWith("dev-") || advertised.has(project)) return;
  advertised.add(project);
  ctx.waitUntil((async () => {
    const directory = await caches.open(DIRECTORY);
    await directory.put(key(env, project.slug), new Response(project.id, {
      headers: { "cache-control": "max-age=259200" },
    }));
  })().catch(() => {}));
}

export async function regionalPreview(env: LiveEnv, slug: string, now: () => number): Promise<LiveProjectConfig | null> {
  if (!env.DURANGO_CONTROL_PLANE_URL) return null;
  try {
    const directory = await caches.open(DIRECTORY);
    const id = await (await directory.match(key(env, slug)))?.text();
    if (!id) return null;
    const ns = env.LIVE_HUB;
    const hub = ns.get(ns.idFromName(projectHubObjectName(id, "global"))) as DurableObjectStub & {
      previewConfigRpc(slug: string): Promise<LiveProjectConfig | null>;
    };
    const project = await hub.previewConfigRpc(slug);
    if (!project || project.slug !== slug || project.id !== id ||
        !localPreview(project) || !(Date.parse(project.expiresAt!) > now())) return null;
    return project;
  } catch {
    return null;
  }
}
