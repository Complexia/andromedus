import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import {
  LiveUsage as LiveUsageImpl,
  type MeterRequest,
  type SliceRequestInput,
  type UsageRpcEnvelope,
} from "./account-usage";
import { hostedAuth } from "./app-auth";
import {
  LiveHosting as LiveHostingImpl,
  serveHosted,
  type HostingChargeOwner,
  type HostingChargeResult,
} from "./hosting";
import { handleWorkerFetch } from "./router";
import type { LiveEnv } from "./types";

export class LiveUsage extends DurableObject<LiveEnv> {
  private readonly impl: LiveUsageImpl;

  constructor(ctx: DurableObjectState, env: LiveEnv) {
    super(ctx, env);
    this.impl = new LiveUsageImpl(ctx, env);
  }

  override fetch(request: Request): Promise<Response> {
    return this.impl.fetch(request);
  }

  override alarm(): Promise<void> {
    return this.impl.alarm();
  }

  meterRpc(input: MeterRequest): Promise<UsageRpcEnvelope> {
    return this.impl.meterRpc(input);
  }

  sliceRpc(input: SliceRequestInput): Promise<UsageRpcEnvelope> {
    return this.impl.sliceRpc(input);
  }
}

export class LiveHosting extends DurableObject<LiveEnv> {
  private readonly impl: LiveHostingImpl;

  constructor(ctx: DurableObjectState, env: LiveEnv) {
    super(ctx, env);
    this.impl = new LiveHostingImpl(ctx, env);
  }

  override fetch(request: Request): Promise<Response> {
    return this.impl.fetch(request);
  }

  override alarm(): Promise<void> {
    return this.impl.alarm();
  }

  chargeReadRpc(owner: HostingChargeOwner, bytes: number): Promise<HostingChargeResult> {
    return this.impl.chargeReadRpc(owner, bytes);
  }
}

// Provider observations are for reconciliation only. Never log guest input,
// return values, exceptions or user-controlled console output here.
export class ComputeTail extends WorkerEntrypoint<LiveEnv, { project: string; release: string }> {
  override tail(events: TraceItem[]) {
    for (const event of events) {
      console.log({ event: "compute.usage", ...this.ctx.props, cpuTime: event.cpuTime,
        wallTime: event.wallTime, outcome: event.outcome });
    }
  }
}

export class HostingService extends WorkerEntrypoint<LiveEnv> {
  authenticate(request: Request): Promise<Response> {
    return hostedAuth(request, this.env);
  }

  override fetch(request: Request): Promise<Response> {
    return serveHosted(request, this.env);
  }
}

export { ScopedRealtimeHub } from "./scoped-realtime";
export { DurangoLiveHub } from "./hub-do";
export { LiveDocs } from "./live-docs";
export { handleWorkerFetch, parseProjectRoute, type ParsedProjectRoute, type WorkerDeps } from "./router";

export default {
  fetch(request: Request, env: LiveEnv, ctx?: ExecutionContext): Promise<Response> {
    return handleWorkerFetch(request, env, undefined, ctx);
  },
};
