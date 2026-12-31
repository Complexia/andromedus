import type { StandaloneSocketAttachment } from "./hub-core";
import type { LiveHubRuntimeContext } from "./types";

export const REFRESH_MS = 60_000;

// Only the hub writes these fields. Retain the original check time across
// hibernation without persisting tokens or extending the refresh interval.
export function canResumeConfig(
  ctx: LiveHubRuntimeContext, socket: StandaloneSocketAttachment | null, now: number,
): boolean {
  const stamp = socket?.configCheck;
  return !!(socket && stamp && ctx.configVersion && ctx.account &&
    ctx.status === "active" && !ctx.isAnonymous && !ctx.protectedApp && !ctx.expiresAt &&
    ctx.projectId === socket.projectId && ctx.projectSlug === socket.projectSlug && ctx.hub === socket.hub &&
    ctx.configVersion === stamp.version && ctx.account.revision === stamp.revision &&
    now >= stamp.at && now - stamp.at < REFRESH_MS);
}
