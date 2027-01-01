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

// A busy room can receive hundreds of frames while the first fresh lookup
// is in flight. Share it only inside this hub and only for the same context.
export class SocketRefresh<T> {
  private pending?: { context: LiveHubRuntimeContext; result: Promise<T> };

  private attempted?: LiveHubRuntimeContext;

  // One speculative attempt per verified context. A failed attempt cannot
  // reset the deadline. At expiry get() joins it or performs a blocking read.
  warm(context: LiveHubRuntimeContext, age: number, lookup: () => Promise<T>) {
    if (age < REFRESH_MS - 2_000 || age >= REFRESH_MS ||
        this.attempted === context || this.pending?.context === context) return;
    this.attempted = context;
    return this.get(context, lookup).catch(() => undefined);
  }

  get(context: LiveHubRuntimeContext, lookup: () => Promise<T>) {
    if (this.pending?.context === context) return this.pending.result;
    const result = lookup().finally(() => {
      if (this.pending?.result === result) this.pending = undefined;
    });
    this.pending = { context, result };
    return result;
  }
}
