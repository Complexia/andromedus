// The shared hub caches attachments and enumerates getWebSockets() for fanout.
// A revoked peer must disappear from that enumeration even if close throws.
// A new isolate rebuilds the quarantine from durable registrations on wake.
export function scopedSockets(ctx: DurableObjectState) {
  const retired = new WeakSet<WebSocket>();
  const retiredOpen = new Set<WebSocket>();
  const attachmentCache = new WeakMap<WebSocket, unknown>();
  // Keep the native DurableObjectState (workerd checks its brand). Limit
  // the wrapper to this instance, preserving tagged socket lookups.
  const list = ctx.getWebSockets.bind(ctx);
  Object.defineProperty(ctx, "getWebSockets", {
    configurable: true,
    value: (tag?: string) => (retiredOpen.size === 0 ? list(tag) : list(tag).filter(ws => !retired.has(ws))),
  });
  function retire(ws: WebSocket) {
    if (!retired.has(ws)) {
      retired.add(ws);
      retiredOpen.add(ws);
      attachmentCache.delete(ws);
    }
    try {
      if (ws.readyState === WebSocket.OPEN) ws.close(4001, "Scope changed");
    } catch { /* An unusable socket cannot block the rest of the sweep. */ }
  }
  function forget(ws: WebSocket) {
    retiredOpen.delete(ws);
    attachmentCache.delete(ws);
  }
  function attachment<T>(ws: WebSocket): T | null {
    if (retired.has(ws)) return null;
    if (attachmentCache.has(ws)) return attachmentCache.get(ws) as T | null;
    try {
      const value = ws.deserializeAttachment() as T | null;
      if (value) attachmentCache.set(ws, value);
      return value;
    } catch { /* A corrupt attachment cannot be authorized. */ }
    return null;
  }
  function prune<T>(valid: (value: T) => boolean) {
    for (const ws of ctx.getWebSockets()) {
      const value = attachment<T>(ws);
      if (!value || !valid(value)) retire(ws);
    }
  }
  return { attachment, retire, forget, prune };
}
