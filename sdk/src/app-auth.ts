export interface DurangoSession {
  token: string;
  /** Absolute expiry in milliseconds since epoch. */
  expiresAt: number;
}

/** Call from a user gesture on the app's hosted origin. Keep the returned session in memory. */
export function signInWithDurango(project: string, signal?: AbortSignal): Promise<DurangoSession> {
  const origin = "https://andromedus.dev";
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(new Error("Sign-in was cancelled."));
    if (!/^[a-z0-9-]{1,63}$/.test(project)) return reject(new Error("Invalid project name."));
    const state = Array.from(crypto.getRandomValues(new Uint8Array(32)), b => b.toString(16).padStart(2, "0")).join("");
    const url = new URL("/api/live/authorize", origin);
    url.searchParams.set("project", project);
    url.searchParams.set("state", state);

    const popup = window.open(url.href, "_blank", "popup,width=520,height=650");
    if (!popup) return reject(new Error("Allow popups to sign in with Durango."));
    const deadline = Date.now() + 300_000;
    const cleanup = () => {
      clearInterval(timer);
      window.removeEventListener("message", receive);
      signal?.removeEventListener("abort", cancel);
      try { popup.close(); } catch { /* Cross-origin browser restrictions. */ }
    };
    const cancel = () => {
      cleanup();
      reject(new Error("Sign-in was cancelled or timed out."));
    };
    const receive = (event: MessageEvent) => {
      if (event.source !== popup || event.origin !== origin ||
          event.data?.type !== "andromedus:session" || event.data.state !== state) return;
      if (Date.now() >= deadline) return cancel();
      const { token, expiresAt } = event.data;
      if (typeof token !== "string" || !token || !Number.isFinite(expiresAt) || expiresAt <= Date.now()) return;
      cleanup();
      resolve({ token, expiresAt });
    };
    const timer = setInterval(() => {
      if (popup.closed || Date.now() >= deadline) cancel();
    }, 750);
    signal?.addEventListener("abort", cancel, { once: true });
    window.addEventListener("message", receive);
  });
}
