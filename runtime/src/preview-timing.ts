export type PreviewSource = "memory" | "directory" | "regional" | "regional-refresh" | "control";
export type HubTiming = { access: number; execution: number; source: "local" | "confirmed" | "lookup" | "coalesced" };

// Only elapsed times measured on the same clock cross the RPC boundary.
export class PreviewTiming {
  private configured = 0;
  private authorized = 0;
  private dispatched = 0;
  constructor(private readonly start: number, private readonly now: () => number) {}
  configDone() { this.configured = this.now(); }
  authDone() { this.authorized = this.now(); }
  dispatch() { this.dispatched = this.now(); }

  finish(response: Response, source: PreviewSource, hub?: HubTiming) {
    if (!response.ok) return response;
    const end = this.now();
    const metrics = [
      metric("config", this.configured - this.start, source),
      metric("auth", this.authorized - this.configured),
      metric("route", this.dispatched - this.authorized),
      metric("rpc", end - this.dispatched),
      metric("edge", end - this.start),
    ];
    if (hub) {
      metrics.push(hubMetrics(hub));
    }
    response.headers.append("server-timing", metrics.join(", "));
    response.headers.append("access-control-expose-headers", "Server-Timing");
    return response;
  }
}

export function hubMetrics(hub: HubTiming) {
  return metric("access", hub.access, hub.source) + ", " + metric("exec", hub.execution);
}

function metric(name: string, elapsed: number, source?: string) {
  return name + ";dur=" + Math.max(0, Math.round(elapsed)) + (source ? ';desc="' + source + '"' : "");
}
