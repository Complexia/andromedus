import { callEdge, projectFetch, type Release } from "./hosting.js";
import { createLiveServer } from "./server.js";
import type { CliIo } from "./cli.js";
import { CONTROL, ID, type Session } from "./launch-auth.js";

interface Handler {
  path: string;
  kind: string;
  visibility: string;
}
export interface LocalContract {
  tables?: string[];
  functions?: Handler[];
}
interface Backend {
  release: string | null;
  version: string | null;
  previous?: { release?: string; version: string; compatible: boolean };
  handlers: Handler[];
}
export function safeSession(data: Session) {
  const costs = data.costs;
  return {
    project: data.project,
    mode: data.mode,
    url: data.hostedOrigin,
    ownerId: data.ownerId,
    handoffUrl:
      data.handoffUrl?.startsWith(CONTROL + "/launch/") &&
      data.handoffUrl.endsWith("/manage") &&
      ID.test(data.handoffUrl.split("/")[4]!)
        ? data.handoffUrl
        : undefined,
    access: data.access,
    providers: data.providers,
    grantExpiresAt: data.expiresAt,
    previewExpiresAt: data.previewExpiresAt,
    ...(data.mode === "preview" && { publicFrontend: true, previewsUrl: CONTROL + "/console/previews" }),
    costs: costs && { plan: costs.plan, monthlyCents: costs.monthlyCents, monthlyEvents: costs.monthlyEvents },
  };
}
export async function verifyRemote(
  io: CliIo,
  session: Session,
  smoke: boolean,
  expected?: LocalContract,
  deployed?: { release?: string; backendRelease?: string },
) {
  const fetchFn = projectFetch(io.fetch ?? fetch);
  const server = createLiveServer({
    url: session.url,
    project: session.project,
    secretKey: session.secretKey,
    fetch: fetchFn,
  });
  const get = <T>(path: string) => callEdge<T>(fetchFn, server.baseUrl, session.secretKey, path);
  // Hosting status reconciles interrupted activations before reading functions.
  const site = await get<Release>("/hosting/status");
  const [backend, schema] = await Promise.all([get<Backend>("/fn/release"), server.schema.get()]);
  const paired =
    !!site.release &&
    !!site.backendRelease &&
    site.backendRelease === backend.release &&
    site.backendVersion === backend.version;
  const rollback =
    paired &&
    !!backend.previous?.compatible &&
    !!site.previous &&
    !!site.previousBackendRelease &&
    site.previousBackendRelease === backend.previous.release &&
    site.previousBackendVersion === backend.previous.version;
  const checks: Record<string, boolean> = {
    paired,
    origin: site.url === session.hostedOrigin,
    schema: !!schema.snapshot,
  };
  if (deployed)
    checks.active =
      !!deployed.release &&
      !!deployed.backendRelease &&
      site.release === deployed.release &&
      backend.release === deployed.backendRelease;
  if (expected?.tables)
    checks.tables = expected.tables.every((name) => schema.tables.some((t) => t.name === name));
  if (expected?.functions)
    checks.handlers = expected.functions.every((f) =>
      backend.handlers.some((h) => h.path === f.path && h.kind === f.kind && h.visibility === f.visibility),
    );
  const pending: string[] = [];
  if (smoke) {
    const origin = session.hostedOrigin;
    const headers = {
      origin,
      "x-andromedus-publishable-key": session.publishableKey,
      "content-type": "application/json",
    };
    const live = await fetchFn(origin, { method: "HEAD", cache: "no-store" }).catch(() => null);
    checks.frontend =
      !!live &&
      live.status === 200 &&
      !!site.release &&
      live.headers.get("x-andromedus-release") === site.release;
    const response = await fetchFn(origin + "/__andromedus/auth/" + session.project + "/session", {
      method: "POST",
      headers,
      body: "{}",
    }).catch(() => null);
    const data = (await response?.json().catch(() => null)) as {
      methods?: Record<string, boolean>;
      session?: unknown;
    } | null;
    checks.authentication =
      !!response?.ok &&
      data?.session === null &&
      !!data.methods &&
      session.providers.length > 0 &&
      session.providers.every((p) => data.methods![p] === true) &&
      (session.access === "public" || data.methods.guest === false);
    const protectedApp = ["private", "organization", "admin"].includes(session.access);
    if (
      protectedApp &&
      backend.handlers.some((f) => f.path === "tasks:list" && f.kind === "query" && f.visibility === "public")
    ) {
      const denied = await fetchFn(server.baseUrl + "/fn/query", {
        method: "POST",
        headers,
        body: JSON.stringify({ path: "tasks:list", args: { roomId: "demo" } }),
      }).catch(() => null);
      checks.anonymousDenied = denied?.status === 401 || denied?.status === 403;
      await denied?.body?.cancel().catch(() => {});
    } else if (protectedApp) pending.push("anonymous_denial");
    if (session.access !== "public") pending.push("real_sign_in", "account_isolation");
    pending.push("realtime_updates", "storage_permissions");
  }
  return {
    ...safeSession(session),
    release: site.release,
    backendRelease: backend.release,
    backendVersion: backend.version,
    previous: site.previous,
    previousBackendRelease: site.previousBackendRelease,
    canRollback: rollback,
    schemaVersion: schema.version,
    tableCount: schema.tables.length,
    handlerCount: backend.handlers.length,
    checks,
    pending,
    ok: Object.values(checks).every(Boolean),
  };
}
