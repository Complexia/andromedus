// Join only explicit relationships in the requested hub's bounded log sample.
// Workload IDs supplied by an application can be reused. These links are hints,
// never a source of identity or authorization.
export function linkedCalls<T extends Record<string, unknown>>(logs: T[], traceId: string) {
  const edges = new Map<string, Set<string>>();
  function link(a: string, b: string) {
    const neighbors = edges.get(a) ?? new Set<string>();
    neighbors.add(b);
    edges.set(a, neighbors);
  }
  for (const log of logs) {
    if (typeof log.traceId !== "string") continue;
    const key = "trace:" + log.traceId;
    const connect = (neighbor: string) => {
      link(key, neighbor);
      link(neighbor, key);
    };
    if (typeof log.parentTraceId === "string") connect("trace:" + log.parentTraceId);
    if (typeof log.workloadId === "string") connect("work:" + log.workloadId);
    if (Array.isArray(log.enqueuedIds)) {
      for (const id of log.enqueuedIds) if (typeof id === "string") connect("work:" + id);
    }
  }
  const seen = new Set(["trace:" + traceId]);
  for (const key of seen) {
    for (const other of edges.get(key) ?? []) seen.add(other);
  }
  return logs.filter(log => typeof log.traceId === "string" && seen.has("trace:" + log.traceId));
}
