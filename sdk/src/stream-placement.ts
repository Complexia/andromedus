import type { LiveLocationHint } from "./location.js";

export interface StreamRoute {
  hub: string;
  /** First creation only. This does not identify the actual data center. */
  locationHint?: LiveLocationHint;
}
export interface StreamProbeTicket extends StreamRoute {
  token: string;
  expiresAt: number;
  probe: true;
}
export interface StreamSession extends StreamRoute {
  token: string;
  expiresAt: number;
  room: string;
}
export interface StreamMeasurement {
  hub: string;
  rttMs: number;
}

export function validateRoutes(routes: readonly StreamRoute[]) {
  if (
    !Array.isArray(routes) ||
    routes.length < 1 ||
    routes.length > 4 ||
    routes.some(
      (r) => typeof r?.hub !== "string" || !/^shard-(0|[1-9]\d*)$/.test(r.hub),
    ) ||
    new Set(routes.map((r) => r.hub)).size !== routes.length
  )
    throw new Error("Expected one to four distinct canonical stream shards.");
}

/** Score only routes measured by the entire party. Persist one decision per match. */
export function selectStreamRoute(
  routes: readonly StreamRoute[],
  reports: readonly (readonly StreamMeasurement[])[],
) {
  validateRoutes(routes);
  if (!Array.isArray(reports) || !reports.length || reports.length > 32)
    throw new Error("Expected one report per player (1–32).");
  const players = reports.map((report) => {
    if (!Array.isArray(report) || report.length > routes.length)
      throw new Error("Invalid route report.");
    const values = new Map<string, number>();
    for (const { hub, rttMs } of report) {
      if (
        values.has(hub) ||
        !routes.some((r) => r.hub === hub) ||
        !Number.isFinite(rttMs) ||
        rttMs < 0 ||
        rttMs > 30_000
      )
        throw new Error("Invalid stream measurement.");
      values.set(hub, rttMs);
    }
    return values;
  });
  const scores = routes.flatMap(({ hub, locationHint }) => {
    const sorted = players
      .flatMap((p) => (p.has(hub) ? [p.get(hub)!] : []))
      .sort((a, b) => a - b);
    if (sorted.length !== players.length) return [];
    const mid = Math.floor(sorted.length / 2);
    const medianMs =
      (sorted[mid]! + sorted[Math.floor((sorted.length - 1) / 2)]!) / 2;
    const worstMs = sorted[sorted.length - 1]!;
    return [
      { hub, locationHint, medianMs, worstMs, firstMs: players[0]!.get(hub)! },
    ];
  });
  if (!scores.length) throw new Error("No common stream route.");
  const tie = (a: StreamRoute, b: StreamRoute) =>
    a.hub < b.hub ? -1 : a.hub > b.hub ? 1 : 0;
  const firstPlayer = [...scores].sort(
    (a, b) => a.firstMs - b.firstMs || tie(a, b),
  )[0]!;
  scores.sort(
    (a, b) =>
      a.medianMs + a.worstMs - (b.medianMs + b.worstMs) ||
      a.worstMs - b.worstMs ||
      tie(a, b),
  );
  return { selected: scores[0]!, firstPlayer, scores };
}
