import { handleWorkerFetch } from "./router";
import type { LiveEnv } from "./types";

export { DurangoLiveHub } from "./hub-do";
export { handleWorkerFetch, parseProjectRoute, type ParsedProjectRoute, type WorkerDeps } from "./router";

export default {
  fetch(request: Request, env: LiveEnv): Promise<Response> {
    return handleWorkerFetch(request, env);
  },
};
