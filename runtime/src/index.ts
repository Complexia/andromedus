import { WorkerEntrypoint } from "cloudflare:workers";
import { hostedAuth } from "./app-auth";
import { serveHosted } from "./hosting";
import { handleWorkerFetch } from "./router";
import type { LiveEnv } from "./types";

export { LiveUsage } from "./account-usage";
export { LiveHosting } from "./hosting";

export class HostingService extends WorkerEntrypoint<LiveEnv> {
  authenticate(request: Request): Promise<Response> {
    return hostedAuth(request, this.env);
  }

  override fetch(request: Request): Promise<Response> {
    return serveHosted(request, this.env);
  }
}

export { DurangoLiveHub } from "./hub-do";
export { handleWorkerFetch, parseProjectRoute, type ParsedProjectRoute, type WorkerDeps } from "./router";

export default {
  fetch(request: Request, env: LiveEnv, ctx?: ExecutionContext): Promise<Response> {
    return handleWorkerFetch(request, env, undefined, ctx);
  },
};
