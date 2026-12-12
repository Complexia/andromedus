import { WorkerEntrypoint } from "cloudflare:workers";
import { serveHosted } from "./hosting";
import { handleWorkerFetch } from "./router";
import type { LiveEnv } from "./types";

export { LiveHosting } from "./hosting";

export class HostingService extends WorkerEntrypoint<LiveEnv> {
  override fetch(request: Request): Promise<Response> {
    return serveHosted(request, this.env);
  }
}

export { DurangoLiveHub } from "./hub-do";
export { handleWorkerFetch, parseProjectRoute, type ParsedProjectRoute, type WorkerDeps } from "./router";

export default {
  fetch(request: Request, env: LiveEnv): Promise<Response> {
    return handleWorkerFetch(request, env);
  },
};
