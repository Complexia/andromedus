import { mintClientToken } from "./client-tokens";
import { resolveHubName } from "./sharding";
import {
  LIVE_LOCATION_HINTS,
  LiveError,
  type LiveLocationHint,
  type LiveProjectConfig,
} from "./types";

export interface StreamRouteClaim {
  projectId: string;
  hub: string;
  locationHint?: LiveLocationHint;
  topic?: string; // absent on a ping-only probe
}

export function checkStreamRoute(
  project: LiveProjectConfig,
  hub: unknown,
  hint: unknown,
) {
  const { shardConfig, limits } = project;
  if (
    project.isAnonymous ||
    project.protectedApp ||
    shardConfig.strategy !== "manual"
  )
    throw new LiveError(
      "forbidden",
      "Stream routing requires a claimed, manually sharded project with server-issued identities.",
    );
  if (
    typeof hub !== "string" ||
    !/^shard-(0|[1-9]\d*)$/.test(hub) ||
    Number(hub.slice(6)) >= shardConfig.shardCount ||
    hub !== resolveHubName({ hub, shardConfig, maxShards: limits.maxShards })
  )
    throw new LiveError("invalid", "Choose a configured shard.");
  if (
    hint !== undefined &&
    !LIVE_LOCATION_HINTS.includes(hint as LiveLocationHint)
  )
    throw new LiveError("invalid", "Invalid stream location hint.");
  return { hub, locationHint: hint as LiveLocationHint | undefined };
}

export async function issueStreamSession(
  project: LiveProjectConfig,
  body: Record<string, unknown>,
  now: number,
) {
  const route = checkStreamRoute(project, body.hub, body.locationHint);
  const probe = body.probe === true;
  if (
    !probe &&
    (typeof body.room !== "string" || !/^[A-Za-z0-9_-]{1,64}$/.test(body.room))
  )
    throw new LiveError("invalid", "Invalid stream room.");
  const topic = probe ? undefined : "auth:stream:locked:" + body.room;
  const issued = await mintClientToken(
    project,
    {
      user: { id: probe ? "probe-" + crypto.randomUUID() : body.userId },
      topics: topic ? [topic] : [],
      expiresInSeconds: probe ? 60 : (body.expiresInSeconds ?? 300),
    },
    now,
    { projectId: project.id, ...route, topic },
  );
  return {
    ...route,
    ...issued,
    ...(probe ? { probe: true } : { room: body.room }),
  };
}
