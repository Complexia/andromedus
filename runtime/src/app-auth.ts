import { bytesToHex, sha256Hex } from "./auth";
import { getProjectConfig } from "./config-store";
import { previewsDisabled } from "./hosted-budgets";
import { isHostedOrigin } from "./hosting";
import type { LiveEnv } from "./types";

// A separate service method for first-party app sessions. Never proxy an
// arbitrary URL or pass site cookies through the static asset handler.
export async function hostedAuth(request: Request, env: LiveEnv, send: (url: string, init: RequestInit) => Promise<Response> = fetch) {
  const url = new URL(request.url);
  const match = /^\/__andromedus\/auth\/([a-z0-9-]{2,48})\/(session|guest|send-code|verify-code|exchange|sign-out|verify-magic|password|security|mfa-(?:start|enroll|disable|verify)|passkey-(?:start|register|delete|options|login))$/.exec(url.pathname);
  const reject = (status: number) => new Response(null, { status, headers: { "cache-control": "no-store" } });
  if (request.method !== "POST" || !match || url.origin !== request.headers.get("origin") ||
      request.headers.get("content-type") !== "application/json") return reject(403);
  const slug = match[1]!;
  const action = match[2]!;
  const project = await getProjectConfig(slug, env);
  if (!project || project.status !== "active" ||
      !(await isHostedOrigin(project.id, url.origin, project.hostedLabel))) return reject(403);
  if (action !== "sign-out" && previewsDisabled(env, project)) return reject(503);
  const headers = new Headers({
    origin: url.origin,
    "content-type": "application/json",
    "x-andromedus-publishable-key": request.headers.get("x-andromedus-publishable-key") ?? "",
  });
  const suffix = (await sha256Hex(project.id + ":" + url.origin)).slice(0, 32);
  const prefix = "__Host-amd_session_" + suffix + "=";
  const session = (request.headers.get("cookie") ?? "").split(";").map(s => s.trim())
    .find(pair => pair.startsWith(prefix) && /^[a-zA-Z0-9:_-]{1,2048}$/.test(pair.slice(prefix.length)));
  if (session) headers.set("cookie", session);
  // A cross-zone fetch can share an egress address with other visitors.
  // Authenticate the original address without sending the control secret.
  const ip = request.headers.get("x-amd-client-ip");
  const secret = env.DURANGO_LIVE_CONTROL_SECRET?.trim();
  if (ip && secret) {
    const timestamp = Date.now().toString();
    const encoder = new TextEncoder();
    const key = await crypto.subtle.importKey("raw", encoder.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    const data = JSON.stringify(["amd-client-ip", timestamp, slug, action, url.origin, ip]);
    const tag = await crypto.subtle.sign("HMAC", key, encoder.encode(data));
    headers.set("x-amd-client-ip", ip);
    headers.set("x-amd-proof", timestamp + "." + bytesToHex(new Uint8Array(tag)));
  }
  const response = await send(`https://andromedus.dev/api/live/app-auth/${slug}/${action}`, {
    method: "POST", body: request.body, headers, redirect: "manual",
  });
  if ((response.status >= 300 && response.status < 400) || !response.headers.get("content-type")?.startsWith("application/json")) return reject(502);
  const reply = new Headers({ "content-type": "application/json", "cache-control": "no-store", "x-content-type-options": "nosniff" });
  for (const cookie of response.headers.getSetCookie()) {
    const pair = cookie.split(";", 1)[0]!;
    const age = /;\s*max-age=(\d+)(?:;|$)/i.exec(cookie)?.[1];
    if (!age || !pair.startsWith(prefix) || !/^[a-zA-Z0-9:_-]{0,2048}$/.test(pair.slice(prefix.length))) continue;
    reply.append("set-cookie", pair + "; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=" + age);
  }
  return new Response(response.body, { status: response.status, headers: reply });
}
