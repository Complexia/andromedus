import { sha256Hex } from "./auth";
import { buildRuntimeContext, getProjectConfig } from "./config-store";
import { projectHubObjectName, resolveHubName } from "./sharding";
import { INTERNAL_CONTEXT_HEADER, INTERNAL_SECRET_AUTHED_HEADER, type LiveEnv } from "./types";

// Accept only a queue on the same project's bounded shard pool. The destination
// uses its existing signed webhook, never a user-supplied URL or credentials.
export async function enqueueShard(
  env: LiveEnv,
  slug: string,
  projectId: string,
  instance: string,
  step: string,
  queue: string,
  shardKey: string,
  body: unknown,
) {
  const project = await getProjectConfig(slug, env);
  if (
    !project ||
    project.id !== projectId ||
    project.isAnonymous ||
    project.status !== "active" ||
    !project.webhookUrl ||
    !env.LIVE_HUB
  )
    throw new Error("Shard queue is unavailable.");
  const hub = resolveHubName({
    shardKey,
    maxShards: project.limits.maxShards,
    shardConfig: project.shardConfig,
  });
  if (hub === "global") throw new Error("Multiple shards required.");
  const key = await sha256Hex(JSON.stringify([projectId, instance, step]));
  const stub = env.LIVE_HUB.get(env.LIVE_HUB.idFromName(projectHubObjectName(projectId, hub)));
  const response = await stub.fetch(
    new Request("https://internal/__live/queues/send", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        [INTERNAL_CONTEXT_HEADER]: JSON.stringify(buildRuntimeContext(project, hub)),
        [INTERNAL_SECRET_AUTHED_HEADER]: "1",
      },
      body: JSON.stringify({ queue, idempotencyKey: key, body: { key, instance, step, shardKey, body } }),
    }),
  );
  if (!response.ok) throw new Error("Destination rejected workflow step.");
  const { id } = await response.json<{ id: string }>();
  return { hub, id, key };
}
