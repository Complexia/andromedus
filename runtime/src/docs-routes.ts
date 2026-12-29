import { buildRuntimeContext } from "./config-store";
import { DOC_CLOSE, DOC_USER_SPACE, docAccess, parseDocId } from "./doc-engine";
import type { DocListing } from "./doc-journal";
import { fnv1a32, projectHubObjectName } from "./sharding";
import {
  INTERNAL_CONTEXT_HEADER, INTERNAL_SUBPROTOCOL_HEADER, INTERNAL_USER_HEADER, LiveError, WS_SUBPROTOCOL_V1,
  type LiveEnv, type LiveProjectConfig, type LiveUser,
} from "./types";

/**
 * Fixed for every plan. Where a document lives follows from its name alone,
 * so changing plans can never leave one behind.
 */
export const DOC_HUBS = 64;
/** Personal documents all share one space, so it gets more than one object. */
const USER_HUBS = 4;

// Both anonymous sandboxes and owned private previews have an expiry.
// Ordinary owned projects never participate in the preview purge path.
export function documentExpiry(project?: { isAnonymous?: boolean; protectedApp?: boolean; expiresAt?: string | null }) {
  if (!project?.isAnonymous && !project?.protectedApp) return Infinity;
  const at = Date.parse(project.expiresAt ?? "");
  return Number.isFinite(at) ? at : Infinity;
}

const hubFor = (key: string) => "docs-" + (fnv1a32(key) % DOC_HUBS);
function hubsForSpace(space: string) {
  if (space !== DOC_USER_SPACE) return [hubFor(space)];
  return [...new Set(Array.from({ length: USER_HUBS }, (_, i) => hubFor(space + "/" + i)))];
}
export function docHub(id: string) {
  const { space, name } = parsed(id);
  return space === DOC_USER_SPACE ? hubFor(space + "/" + (fnv1a32(name) % USER_HUBS)) : hubFor(space);
}

function parsed(id: unknown) {
  try { return parseDocId(id); }
  catch (error) { throw new LiveError("invalid", (error as Error).message); }
}

function stub(env: LiveEnv, projectId: string, hub: string) {
  if (!env.LIVE_DOCS) throw new LiveError("unavailable", "Live documents are not set up on this server.", 503);
  return env.LIVE_DOCS.get(env.LIVE_DOCS.idFromName(projectHubObjectName(projectId, hub)));
}

/**
 * Browsers cannot see why an upgrade was refused, and would retry forever.
 * Accept the connection and close it with the reason instead.
 */
export function refuseSocket(code: number, message: string, status: number, protocol: string | null): Response {
  if (typeof WebSocketPair === "undefined") return Response.json({ error: "forbidden", message }, { status });
  const pair = new WebSocketPair();
  pair[1].accept();
  pair[1].close(code, message.slice(0, 120));
  return new Response(null, { status: 101, webSocket: pair[0], headers: protocol ? { "sec-websocket-protocol": protocol } : {} });
}

export async function openDocument(env: LiveEnv, project: LiveProjectConfig, url: URL, offeredV1: boolean,
  user: LiveUser | null, expiresAt: number | null): Promise<Response> {
  const protocol = offeredV1 ? WS_SUBPROTOCOL_V1 : null;
  const doc = url.searchParams.get("doc") ?? "";
  let access;
  try { access = docAccess(doc, user, project.authConfig.mode === "open"); }
  catch (error) { return refuseSocket(DOC_CLOSE.invalid, (error as Error).message, 400, protocol); }
  if (!access) return refuseSocket(DOC_CLOSE.forbidden, "No access to this document.", 403, protocol);
  const clients = (url.searchParams.get("clients") ?? "").split(",").filter(id => /^[\w-]{1,40}$/.test(id)).slice(0, 16);
  const hub = docHub(doc);
  const identity = JSON.stringify({ user: user && { id: user.id }, expiresAt, doc, write: access === "write", clients })
    // Header values are bytes.
    .replace(/[^\x20-\x7e]/g, ch => "\\u" + ch.charCodeAt(0).toString(16).padStart(4, "0"));
  return stub(env, project.id, hub).fetch("https://internal/ws", { headers: {
    upgrade: "websocket",
    [INTERNAL_CONTEXT_HEADER]: JSON.stringify(buildRuntimeContext(project, hub)),
    [INTERNAL_USER_HEADER]: identity,
    ...(protocol && { [INTERNAL_SUBPROTOCOL_HEADER]: protocol }),
  } });
}

/** `POST /docs/get|change|delete|list`, for a server key. */
export async function documentRequest(env: LiveEnv, project: LiveProjectConfig, action: string, body: Record<string, unknown>) {
  const send = (hub: string, payload: unknown) => stub(env, project.id, hub).fetch("https://internal/" + action, {
    method: "POST", body: JSON.stringify(payload),
    headers: { "content-type": "application/json", [INTERNAL_CONTEXT_HEADER]: JSON.stringify(buildRuntimeContext(project, hub)) },
  });
  if (action !== "list") return send(docHub(parsed(body.id).id), { id: body.id, ops: body.ops });

  const { space, prefix = "", after, limit = 100 } = body;
  if (typeof prefix !== "string" || (after !== undefined && typeof after !== "string") ||
      typeof limit !== "number" || !Number.isInteger(limit) || limit < 1 || limit > 1000)
    throw new LiveError("invalid", "Expected a space, and optionally a prefix, after and a limit from 1 to 1000.");
  parsed(space + "/x");
  const pages = await Promise.all(hubsForSpace(space as string).map(hub => send(hub, { prefix: space + "/" + prefix, after, limit })));
  const failed = pages.find(page => !page.ok);
  if (failed || pages.length === 1) return failed ?? pages[0]!;
  const docs = (await Promise.all(pages.map(page => page.json<{ docs: DocListing[] }>()))).flatMap(page => page.docs)
    .sort((a, b) => a.id < b.id ? -1 : 1).slice(0, limit);
  return Response.json({ docs });
}

/** Purges, or with `disconnect` only closes, every document of a project. */
export async function closeDocHubs(env: LiveEnv, projectId: string,
  disconnect?: { reason: string; suspend: boolean; current: LiveProjectConfig | null }): Promise<number> {
  if (!env.LIVE_DOCS) return 0;
  let closed = 0, failed = false;
  for (let i = 0; i < DOC_HUBS; i += 16) {
    await Promise.all(Array.from({ length: 16 }, async (_, j) => {
      const hub = "docs-" + (i + j);
      try {
        const response = await stub(env, projectId, hub).fetch("https://internal/" + (disconnect ? "disconnect" : "purge"), {
          method: "POST", body: JSON.stringify({ reason: disconnect?.reason, suspend: disconnect?.suspend }),
          headers: disconnect?.current ? { [INTERNAL_CONTEXT_HEADER]: JSON.stringify(buildRuntimeContext(disconnect.current, hub)) } : {},
        });
        const result = await response.json<{ closedSockets: number }>();
        if (!response.ok || !Number.isSafeInteger(result.closedSockets)) throw new Error();
        closed += result.closedSockets;
      } catch { failed = true; }
    }));
  }
  if (failed) throw new LiveError("unavailable", "Document cleanup failed.", 503);
  return closed;
}
