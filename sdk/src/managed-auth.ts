import type { ClientFetchLike } from "./client.js";
import { AndromedusError } from "./types.js";

export type AppAuthMode = "guest" | "managed";
export type SignInMethods = { guest: boolean; email: boolean; google: boolean };
export type AppUser = {
  id: string;
  name: string | null;
  email: string | null;
  image: string | null;
  provider: keyof SignInMethods;
  isAnonymous: boolean;
};
export type AppSession = { token: string; expiresAt: number; user: AppUser };
export interface AppAuthOptions {
  project: string;
  publishableKey: string;
  /** Automatically start a guest session, or show the available sign-in methods. */
  mode?: AppAuthMode;
  /** Override the auth service for local development or self-hosting. */
  authOrigin?: string;
  fetch?: ClientFetchLike;
}

export type AppAuthState = {
  session: AppSession | null;
  methods: SignInMethods | null;
  /** A Google account with an external mailbox needs a one-time email check. */
  verificationEmail: string | null;
  isLoading: boolean;
  error: Error | null;
};

type GoogleVerification = { email: string; challenge: string };
const initial: AppAuthState = { session: null, methods: null, verificationEmail: null, isLoading: true, error: null };
// Refresh before the live client's one-minute WebSocket refresh timer.
// Near a project/session deadline, do not keep requesting the same grant.
const leadMs = 75_000;
const asError = (value: unknown) => value instanceof Error ? value : new Error("Sign-in failed.");

function googlePopup(url: URL, project: string, signal: AbortSignal) {
  return new Promise<string>((resolve, reject) => {
    const state = Array.from(crypto.getRandomValues(new Uint8Array(32)), x => x.toString(16).padStart(2, "0")).join("");
    url.searchParams.set("state", state);
    url.searchParams.set("origin", window.location.origin);
    const popup = window.open(url.href, "_blank", "popup,width=500,height=660");
    if (!popup) return reject(new Error("Allow popups to sign in with Google."));
    const deadline = Date.now() + 300_000;
    const done = () => {
      clearInterval(interval);
      window.removeEventListener("message", receive);
      signal.removeEventListener("abort", cancel);
      try { popup.close(); } catch { /* Cross-origin window. */ }
    };
    const cancel = () => { done(); reject(new Error("Google sign-in was cancelled or timed out.")); };
    const receive = (event: MessageEvent) => {
      if (event.origin !== url.origin || event.source !== popup || event.data?.state !== state) return;
      if (event.data.type === "andromedus:google:error") {
        done();
        reject(new Error("Google sign-in failed or was cancelled. Try again."));
        return;
      }
      if (event.data.type === "andromedus:google:ready" && event.data.project === project) {
        popup.postMessage({ type: "andromedus:google:confirm", state, project }, url.origin);
        return;
      }
      if (event.data.type !== "andromedus:google" ||
          typeof event.data.code !== "string" || !/^[a-f0-9]{64}$/.test(event.data.code)) return;
      if (Date.now() >= deadline) return cancel();
      done();
      resolve(event.data.code);
    };
    const interval = setInterval(() => { if (popup.closed || Date.now() >= deadline) cancel(); }, 750);
    window.addEventListener("message", receive);
    signal.addEventListener("abort", cancel, { once: true });
  });
}

/**
 * A browser session for one app. Only the short-lived grant lives in JS.
 * Cookies are HTTP-only. Messages between tabs never carry a credential.
 */
export function createAppAuth(options: AppAuthOptions) {
  if (!/^[a-z0-9][a-z0-9-]{1,47}$/.test(options.project) || !options.publishableKey) {
    throw new Error("Andromedus Auth needs a project slug and publishable key.");
  }
  const control = new URL(options.authOrigin ?? "https://andromedus.dev");
  if (control.protocol !== "https:" && !(control.protocol === "http:" &&
      ["localhost", "127.0.0.1", "[::1]"].includes(control.hostname))) throw new Error("Use HTTPS for authentication.");
  const path = "/api/live/app-auth/" + options.project + "/";
  const channelName = "andromedus:auth:" + control.origin + ":" + options.project;
  const listeners = new Set<() => void>();
  let current = initial;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let channel: BroadcastChannel | undefined;
  let popup: AbortController | undefined;
  let verification: GoogleVerification | undefined;
  let pending: Promise<AppSession | null> | undefined;
  let tail: Promise<unknown> = Promise.resolve();
  let active = false;
  let refreshAt = 0;
  let revision = 0;

  function schedule() {
    clearTimeout(timer);
    if (!active || !current.session) return;
    const delay = refreshAt - Date.now();
    timer = setTimeout(() => { void restore().catch(() => {}); }, Math.max(1000, delay));
  }

  function update(state: AppAuthState) {
    current = state;
    if (state.session) {
      const remaining = state.session.expiresAt - Date.now();
      refreshAt = state.error ? Date.now() + Math.min(10_000, remaining)
        : state.session.expiresAt - Math.min(leadMs, remaining / 4);
    }
    schedule();
    for (const listener of listeners) listener();
  }

  async function request(action: string, body = {}) {
    const hosted = !options.authOrigin && typeof window !== "undefined" && window.location.hostname.endsWith(".durango.run");
    const url = hosted ? window.location.origin + "/__andromedus/auth/" + options.project + "/" : control.origin + path;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 25_000);
    try {
      const response = await (options.fetch ?? fetch)(url + action, {
        method: "POST", credentials: "include", cache: "no-store", redirect: "error",
        headers: { "content-type": "application/json", "x-andromedus-publishable-key": options.publishableKey },
        signal: controller.signal, body: JSON.stringify(body),
      });
      const data = await response.json().catch(() => null) as
        | { methods: SignInMethods; session: AppSession | null; error?: string; ok?: boolean; verification?: GoogleVerification } | null;
      if (!response.ok) throw new AndromedusError(
        response.status === 429 ? "limit_exceeded" : response.status >= 500 ? "unavailable" : "unauthorized",
        data?.error || "Sign-in failed. Check the app’s authentication settings.", { status: response.status },
      );
      if (!data || (action === "send-code" ? data.ok !== true :
          !data.methods || (data.session !== null && (!data.session?.user?.id || !data.session.token ||
            !Number.isFinite(data.session.expiresAt) || data.session.expiresAt <= Date.now())))) {
        throw new Error("Invalid Andromedus Auth response.");
      }
      return data;
    } finally { clearTimeout(timeout); }
  }

  // Serialize cookie changes locally and, where supported, across tabs.
  // A late refresh must never overwrite a newer sign-in or sign-out.
  function run(action: string, body = {}, startGuest = false) {
    // A visibility event may queue a refresh behind a user action. Do
    // not let it suppress the action's result or the cross-tab signal.
    const version = action === "session" ? revision : ++revision;
    const operation = async () => {
      try {
        let data = await request(action, body);
        if (startGuest && !data.session && data.methods.guest &&
            (options.mode === "guest" || (!data.methods.google && !data.methods.email))) {
          data = await request("guest");
        }
        if (version === revision) {
          if (action === "exchange" && data.verification) {
            if (!data.methods.google || !data.verification.email || !data.verification.challenge) {
              throw new Error("Invalid Google verification response.");
            }
            verification = data.verification;
            update({ ...current, methods: data.methods, verificationEmail: verification.email, isLoading: false, error: null });
            return null;
          }
          if (action !== "session" || !data.methods.google || data.session?.user.id !== current.session?.user.id) {
            verification = undefined;
          }
          update({
            session: data.session, methods: data.methods, verificationEmail: verification?.email ?? null,
            isLoading: false, error: null,
          });
          if (action !== "session") channel?.postMessage("changed");
        }
        return current.session;
      } catch (err) {
        if (version === revision) {
          const expired = !current.session || current.session.expiresAt <= Date.now();
          const rejected = action === "session" && err instanceof AndromedusError && [401, 403].includes(err.status);
          if (action === "session") {
            update({ ...current, session: expired || rejected ? null : current.session, isLoading: false, error: asError(err) });
          }
        }
        throw err;
      }
    };
    const next = tail.then(async () =>
      typeof navigator !== "undefined" && navigator.locks?.request
        ? navigator.locks.request(channelName, operation)
        : operation());
    tail = next.catch(() => {});
    return next;
  }

  function restore(startGuest = false) {
    if (!pending) {
      pending = run("session", {}, startGuest).finally(() => { pending = undefined; });
    }
    return pending;
  }

  function connect() {
    active = true;
    const sync = () => { void restore().catch(() => {}); };
    const resume = () => { if (document.visibilityState !== "hidden") sync(); };
    const show = (event: PageTransitionEvent) => { if (event.persisted) resume(); };
    if (typeof window !== "undefined") {
      if (window.BroadcastChannel) {
        channel = new window.BroadcastChannel(channelName);
        channel.onmessage = sync;
      }
      window.addEventListener("pageshow", show);
      document.addEventListener("visibilitychange", resume);
    }
    void restore(true).catch(() => {});
    return () => {
      active = false;
      clearTimeout(timer);
      popup?.abort();
      channel?.close();
      channel = undefined;
      if (typeof window !== "undefined") {
        window.removeEventListener("pageshow", show);
        document.removeEventListener("visibilitychange", resume);
      }
    };
  }

  return {
    connect,
    getSnapshot: () => current,
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => { listeners.delete(listener); };
    },
    restore,
    async getToken() {
      if (current.isLoading) await restore(true);
      else if (current.session && Date.now() >= refreshAt) await restore();
      return current.session?.token ?? null;
    },
    signInAsGuest: () => run("guest"),
    async sendCode(email: string) {
      await request("send-code", { email: email.trim() });
    },
    verifyCode: (email: string, otp: string) => run("verify-code", {
      email: email.trim(), otp: otp.trim(),
      ...(verification?.email === email.trim().toLowerCase() && { googleChallenge: verification.challenge }),
    }),
    async signInWithGoogle() {
      popup?.abort();
      const controller = popup = new AbortController();
      try {
        const code = await googlePopup(new URL(path + "google", control), options.project, controller.signal);
        return await run("exchange", { code });
      } finally {
        if (popup === controller) popup = undefined;
      }
    },
    cancelGoogle() {
      popup?.abort();
      if (verification) {
        verification = undefined;
        update({ ...current, verificationEmail: null });
      }
    },
    signOut() {
      popup?.abort();
      return run("sign-out");
    },
  };
}

export type AppAuthClient = ReturnType<typeof createAppAuth>;
