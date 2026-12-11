import { LiveError, type LiveProjectShardConfig } from "./types";

export const DEFAULT_HUB = "global";
export const MAX_HUB_LENGTH = 96;

const PROJECT_ID_RE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;
const HUB_RE = /^[A-Za-z0-9][A-Za-z0-9:_.-]{0,95}$/;
const SHARD_HUB_RE = /^shard-(0|[1-9]\d*)$/;
const MAX_PROJECT_SHARDS = 1024;

export function validateProjectId(projectId: string): string {
  if (typeof projectId !== "string" || !PROJECT_ID_RE.test(projectId)) {
    throw new LiveError("invalid", `Invalid project id ${JSON.stringify(projectId)}.`);
  }
  return projectId;
}

export function validateHub(hub?: string | null): string {
  if (hub === undefined || hub === null || hub === "") return DEFAULT_HUB;
  if (typeof hub !== "string" || hub.length > MAX_HUB_LENGTH || !HUB_RE.test(hub)) {
    throw new LiveError(
      "invalid",
      `Invalid hub name ${JSON.stringify(hub)}: use 1-${MAX_HUB_LENGTH} chars from A-Z, a-z, 0-9, :, _, -, .`,
    );
  }
  return hub;
}

/**
 * Strictly isolates Durable Object storage per tenant project.
 * Two distinct projects can never resolve to the same Durable Object name.
 */
export function projectHubObjectName(projectId: string, hub: string): string {
  const safeProjectId = validateProjectId(projectId);
  const safeHub = validateHub(hub);
  return `proj:${safeProjectId}:hub:${safeHub}`;
}

/** Deterministic 32-bit FNV-1a hash (unsigned). */
export function fnv1a32(input: string): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < input.length; i++) {
    hash ^= input.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return hash >>> 0;
}

export interface ResolveHubNameInput {
  hub?: string | null;
  shardKey?: string | null;
  topic?: string | null;
  shardConfig?: LiveProjectShardConfig | null;
  maxShards?: number;
}

/**
 * Deterministically maps an arbitrary key (custom hub, queue name, workflow id)
 * into a project's bounded shard space so callers can never mint unbounded
 * Durable Objects beyond `maxShards`.
 */
export function resolveBoundedHubForKey(key: string, maxShards?: number): string {
  const safeMax =
    typeof maxShards === "number" && Number.isFinite(maxShards) && maxShards >= 1
      ? Math.min(MAX_PROJECT_SHARDS, Math.floor(maxShards))
      : 1;
  if (safeMax <= 1) return DEFAULT_HUB;
  return `shard-${fnv1a32(key) % safeMax}`;
}

/**
 * Lists every possible Durable Object hub name a project with `maxShards` can
 * occupy (`["global"]` when `maxShards <= 1`, otherwise `"global"` plus
 * `shard-0`..`shard-(maxShards-1)`). Used for complete storage purge on project
 * deletion or anonymous sandbox expiration.
 */
export function listPossibleProjectHubs(maxShards?: number): string[] {
  const safeMax =
    typeof maxShards === "number" && Number.isFinite(maxShards) && maxShards >= 1
      ? Math.min(MAX_PROJECT_SHARDS, Math.floor(maxShards))
      : 1;
  if (safeMax <= 1) return [DEFAULT_HUB];
  const hubs: string[] = [DEFAULT_HUB];
  for (let i = 0; i < safeMax; i += 1) {
    hubs.push(`shard-${i}`);
  }
  return hubs;
}

/**
 * Resolves the target hub shard name for a WebSocket or server RPC call:
 * 1. Explicit `hub`: `"global"` stays `"global"`; when `maxShards <= 1`, all hubs map to `"global"`;
 *    canonical `shard-<N>` (no leading zeros) is checked against `maxShards`;
 *    any other custom hub name (including non-canonical `shard-00`, etc.) is deterministically
 *    bounded into `shard-0..shard-(maxShards-1)`.
 * 2. Explicit `shardKey` OR (`shardConfig.strategy === "auto"` with `shardCount > 1` and a `topic`):
 *    deterministically hashed via FNV-1a into `shard-${hash % effectiveShardCount}` (capped at `maxShards`).
 * 3. Otherwise `"global"`.
 *
 * Invariant: for every input, the returned hub name is strictly contained in `listPossibleProjectHubs(maxShards)`.
 */
export function resolveHubName(input: ResolveHubNameInput): string {
  const maxShards =
    typeof input.maxShards === "number" && Number.isFinite(input.maxShards) && input.maxShards >= 1
      ? Math.min(MAX_PROJECT_SHARDS, Math.floor(input.maxShards))
      : 1;

  if (typeof input.hub === "string" && input.hub.trim().length > 0) {
    const validated = validateHub(input.hub.trim());
    if (validated === DEFAULT_HUB || maxShards <= 1) {
      return DEFAULT_HUB;
    }
    const shardMatch = SHARD_HUB_RE.exec(validated);
    if (shardMatch) {
      const idx = Number(shardMatch[1]);
      if (!Number.isSafeInteger(idx) || idx < 0 || idx >= maxShards) {
        throw new LiveError(
          "limit_exceeded",
          `Requested shard ${JSON.stringify(validated)} exceeds project maxShards (${maxShards}).`,
          429,
        );
      }
      return `shard-${idx}`;
    }
    // Bound arbitrary custom hub names (including non-canonical shard-00 etc.) into the project's
    // canonical shard pool so callers can never bypass maxShards / purge enumeration.
    return resolveBoundedHubForKey(validated, maxShards);
  }

  const configuredCount =
    input.shardConfig &&
    typeof input.shardConfig.shardCount === "number" &&
    Number.isFinite(input.shardConfig.shardCount) &&
    input.shardConfig.shardCount >= 1
      ? Math.floor(input.shardConfig.shardCount)
      : undefined;

  const trimmedShardKey = typeof input.shardKey === "string" ? input.shardKey.trim() : "";
  if (trimmedShardKey.length > 0) {
    if (maxShards <= 1) return DEFAULT_HUB;
    const requested = configuredCount !== undefined && configuredCount > 1 ? configuredCount : maxShards;
    const effectiveShardCount = Math.max(1, Math.min(requested, maxShards));
    const idx = fnv1a32(trimmedShardKey) % effectiveShardCount;
    return `shard-${idx}`;
  }

  const effectiveAutoShards = Math.max(1, Math.min(configuredCount ?? 1, maxShards));
  const trimmedTopic = typeof input.topic === "string" ? input.topic.trim() : "";
  if (input.shardConfig?.strategy === "auto" && effectiveAutoShards > 1 && trimmedTopic.length > 0) {
    const idx = fnv1a32(trimmedTopic) % effectiveAutoShards;
    return `shard-${idx}`;
  }

  return DEFAULT_HUB;
}
