import { randomProof } from "./auth-browser.js";

const request = "andromedus:sso:request";
const response = "andromedus:sso:response";
const validProof = (value: unknown): value is string =>
  typeof value === "string" && /^[a-f0-9]{64}$/.test(value);

function httpsOrigin(origin: unknown): origin is string {
  if (typeof origin !== "string" || !origin.startsWith("https://") || origin.includes("*")) return false;
  try { return new URL(origin).origin === origin; } catch { return false; }
}

export function trustedParents(origins?: string[]) {
  return typeof window !== "undefined" && window.parent && window.parent !== window && Array.isArray(origins)
    ? [...new Set(origins.filter(httpsOrigin))] : [];
}

type Grant = { parentOrigin: string; nonce: string; code: string };

// Only the immediate host sees this request. Never broadcast to arbitrary
// ancestors or use a referrer, query string or frame-provided allowlist.
export function askParent(project: string, origins: string[], signal: AbortSignal) {
  return new Promise<Grant | null>(resolve => {
    if (signal.aborted || !origins.length) return resolve(null);
    const child = window;
    const parent = child.parent;
    const nonce = randomProof();
    const finish = (grant: Grant | null) => {
      clearTimeout(timer);
      child.removeEventListener("message", receive);
      signal.removeEventListener("abort", cancel);
      resolve(grant);
    };
    const cancel = () => finish(null);
    const receive = (event: MessageEvent) => {
      const data = event.data;
      if (event.source !== parent || !origins.includes(event.origin) || data?.type !== response ||
          data.project !== project || data.nonce !== nonce) return;
      if (data.code === null) cancel();
      else if (validProof(data.code)) finish({ parentOrigin: event.origin, nonce, code: data.code });
    };
    const timer = setTimeout(cancel, 8000);
    signal.addEventListener("abort", cancel, { once: true });
    child.addEventListener("message", receive);
    try {
      for (const origin of origins) parent.postMessage({ type: request, project, nonce }, origin);
    } catch { cancel(); }
  });
}

// Bind the listener to one live WindowProxy. A redirect, remount or teardown
// during authorization must never deliver the reply to a different frame.
export function serveFrame(frame: HTMLIFrameElement, { project, origin }: { project: string; origin: string },
  authorize: (nonce: string) => Promise<string | null>) {
  const child = frame.contentWindow;
  if (!child || !httpsOrigin(origin) || !/^[a-z0-9][a-z0-9-]{1,47}$/.test(project)) {
    throw new Error("Provide a mounted iframe, project slug and exact HTTPS app origin.");
  }
  let active = true;
  let pending = false;
  const receive = async (event: MessageEvent) => {
    const data = event.data;
    if (pending || event.source !== child || frame.contentWindow !== child || event.origin !== origin ||
        data?.type !== request || data.project !== project || !validProof(data.nonce)) return;
    const nonce = data.nonce;
    pending = true;
    const code = await authorize(nonce).catch(() => null);
    pending = false;
    if (!active || frame.contentWindow !== child) return;
    child.postMessage({ type: response, project, nonce, code: validProof(code) ? code : null }, origin);
  };
  window.addEventListener("message", receive);
  return () => {
    active = false;
    window.removeEventListener("message", receive);
  };
}
