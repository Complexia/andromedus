import { authPopup, randomProof, digest, magicReturn, passkey, type SocialProvider } from "./auth-browser.js";
import { askParent, serveFrame, trustedParents } from "./auth-frame.js";
export type { SocialProvider } from "./auth-browser.js";
import type { SnapshotRefs, SnapshotArgs } from "./functions.js";
import { createLiveClient, type ClientFetchLike } from "./client.js";
import { AndromedusError } from "./types.js";

export type AppAuthMode = "guest" | "managed" | "lazy";
export type SignInMethod = SocialProvider | "guest" | "email" | "magic" | "password" | "passkey" | "sso";
export type SignInMethods = { guest: boolean; email: boolean; google: boolean } &
  Partial<Record<SignInMethod | "mfa", boolean>>;
export type MailPurpose = "email" | "signup" | "social" | "password-signup" | "reset" | "magic";
export type AuthBranding = { accent?: string; logo?: string; template?: "standard" | "minimal" | "dark" };
export type AccountSecurity = { mfa: boolean; recoveryRemaining: number; passkeys: { id: string; createdAt: string }[] };
export type AuthenticatorSetup = { ticket: string; qr: string; secret: string };
export const hasAccountSignIn = (methods: SignInMethods | null) =>
  !!methods && Object.entries(methods).some(([name, on]) => on && name !== "guest" && name !== "mfa" && name !== "sso");
export type AppUser = {
  id: string;
  name: string | null;
  email: string | null;
  image: string | null;
  provider: SignInMethod;
  isAnonymous: boolean;
  /** Display hints for managed members. Authorize data in functions with requireAccess. */
  organizationId?: string;
  roles?: string[];
};
export type AppSession = { token: string; expiresAt: number; user: AppUser };
export interface AppAuthOptions {
  project: string;
  publishableKey: string;
  /** Trusted API origin for authenticated snapshots. Defaults to the managed runtime. */
  runtimeUrl?: string;
  /** Use lazy to defer guests even for guest-only projects. */
  mode?: AppAuthMode;
  /** Override the auth service for local development or self-hosting. */
  authOrigin?: string;
  fetch?: ClientFetchLike;
}

export type AppAuthState = {
  session: AppSession | null;
  methods: SignInMethods | null;
  branding?: AuthBranding;
  requiresMfa?: boolean;
  canSignInWithParent?: boolean;
  verificationProvider?: SocialProvider;
  /** A social identity may need a one-time mailbox ownership check. */
  verificationEmail: string | null;
  isLoading: boolean;
  error: Error | null;
};

type SocialVerification = { email: string; challenge: string; provider: SocialProvider };
type Reply = { methods: SignInMethods; session: AppSession | null; branding?: AuthBranding; trustedParents?: string[];
  verification?: SocialVerification; mfa?: { ticket: string } };
const initial: AppAuthState = { session: null, methods: null, verificationEmail: null, isLoading: true, error: null };
// Refresh before the live client's one-minute WebSocket refresh timer.
// Near a project/session deadline, do not keep requesting the same grant.
const leadMs = 75_000;
const asError = (value: unknown) => value instanceof Error ? value : new Error("Sign-in failed.");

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
  let verification: SocialVerification | undefined;
  let secondFactor: string | undefined;
  const magicKey = channelName + ":magic";
  let pending: Promise<AppSession | null> | undefined;
  let tail: Promise<unknown> = Promise.resolve();
  let active = false;
  let refreshAt = 0;
  let revision = 0;
  let handshake: AbortController | undefined;
  let embedded = false;
  let directUser: string | undefined;
  let paused = false;
  const pauseKey = channelName + ":sso-paused";
  const frames = new Set<() => void>();

  function pauseParent(value: boolean) {
    paused = value;
    try {
      if (value) window.localStorage.setItem(pauseKey, "1");
      else window.localStorage.removeItem(pauseKey);
    } catch { /* Keep the decision in memory when storage is disabled. */ }
  }

  function parentPaused() {
    try { return paused || window.localStorage.getItem(pauseKey) === "1"; }
    catch { return paused; }
  }

  function schedule() {
    clearTimeout(timer);
    if (!active || !current.session) return;
    const delay = refreshAt - Date.now();
    timer = setTimeout(() => { void restore().catch(() => {}); }, Math.max(1000, delay));
  }

  function update(state: AppAuthState) {
    if (state.session?.user.id !== current.session?.user.id) {
      for (const stop of frames) stop();
    }
    current = state;
    if (state.session) {
      const remaining = state.session.expiresAt - Date.now();
      refreshAt = state.error ? Date.now() + Math.min(10_000, remaining)
        : state.session.expiresAt - Math.min(leadMs, remaining / 4);
    }
    schedule();
    for (const listener of listeners) listener();
  }

  async function fetchJSON<T>(action: string, body = {}, controller = new AbortController()): Promise<T> {
    const hosted = !options.authOrigin && typeof window !== "undefined" && window.location.hostname.endsWith(".durango.run")
      && !window.location.hostname.startsWith("metaloot--");
    const url = hosted ? window.location.origin + "/__andromedus/auth/" + options.project + "/" : control.origin + path;
    const timeout = setTimeout(() => controller.abort(), 25_000);
    try {
      const response = await (options.fetch ?? fetch)(url + action, {
        method: "POST", credentials: "include", cache: "no-store", redirect: "error",
        headers: { "content-type": "application/json", "x-andromedus-publishable-key": options.publishableKey },
        signal: controller.signal, body: JSON.stringify(body),
      });
      const data = await response.json().catch(() => null) as (T & { error?: string }) | null;
      if (!response.ok) throw new AndromedusError(
        response.status === 429 ? "limit_exceeded" : response.status >= 500 ? "unavailable" : "unauthorized",
        data?.error || "Sign-in failed. Check the app’s authentication settings.", { status: response.status },
      );
      if (!data || typeof data !== "object") throw new Error("Invalid Andromedus Auth response.");
      return data;
    } finally { clearTimeout(timeout); }
  }

  async function request(action: string, body = {}, controller?: AbortController) {
    const data = await fetchJSON<Reply>(action, body, controller);
    if (!data.methods || (data.session !== null && (!data.session?.user?.id || !data.session.token ||
        !Number.isFinite(data.session.expiresAt) || data.session.expiresAt <= Date.now()))) {
      throw new Error("Invalid Andromedus Auth response.");
    }
    // The guest endpoint can return a previously signed-in account.
    if (embedded && action === "guest" && !data.session?.user.isAnonymous) data.session = null;
    return data;
  }

  // Embedded identity is valid only for this launch. A regular session cookie
  // in this partition may belong to the last person who used the host.
  async function fromParent(data: Reply, parents: string[]) {
    if (directUser && data.session?.user.id === directUser) return data;
    if (!data.session?.user.isAnonymous) data.session = null;
    if (!parents.length || parentPaused() || verification || secondFactor || popup) return data;
    const controller = handshake = new AbortController();
    try {
      const proof = await askParent(options.project, parents, controller.signal);
      if (proof && !controller.signal.aborted) {
        const result = await request("sso-redeem", proof, controller);
        if (result.session?.user.provider === "sso" && !result.session.user.isAnonymous) return result;
      }
    } catch { /* A denied or expired launch falls back to the app's own sign-in. */ }
    finally { handshake = undefined; }
    return data;
  }

  /** Enable one signed-in host account to launch one trusted frame. */
  function connectFrame(frame: HTMLIFrameElement, target: { project: string; origin: string }) {
    const user = current.session?.user;
    if (!user || user.isAnonymous || user.provider === "sso") throw new Error("Sign in before launching the app.");
    const { project, origin } = target;
    const detach = serveFrame(frame, { project, origin }, async nonce => {
      if (current.session?.user.id !== user.id) return null;
      const version = revision;
      const { code } = await fetchJSON<{ code: string }>("sso-authorize", { project, origin, nonce, userId: user.id });
      return version === revision && current.session?.user.id === user.id ? code : null;
    });
    const stop = () => { detach(); frames.delete(stop); };
    frames.add(stop);
    return stop;
  }

  // Serialize cookie changes locally and, where supported, across tabs.
  // A late refresh must never overwrite a newer sign-in or sign-out.
  function run(action: string, body = {}, startGuest = false) {
    // A visibility event may queue a refresh behind a user action. Do
    // not let it suppress the action's result or the cross-tab signal.
    const version = action === "session" ? revision : ++revision;
    if (action !== "session") handshake?.abort();
    const operation = async () => {
      try {
        let data = await request(action, body);
        let canSignInWithParent = current.canSignInWithParent;
        if (action === "session" && version === revision) {
          const parents = options.mode === "guest" ? [] : trustedParents(data.trustedParents);
          canSignInWithParent = parents.length > 0;
          embedded ||= canSignInWithParent;
          if (embedded) data = await fromParent(data, parents);
        }
        if (version === revision && startGuest && options.mode !== "lazy" && !data.session && data.methods.guest &&
            (options.mode === "guest" || !hasAccountSignIn(data.methods))) {
          data = await request("guest");
        }
        if (version === revision) {
          const unchanged = action === "session" && data.session?.user.id === current.session?.user.id;
          if (!unchanged) {
            verification = undefined;
            secondFactor = undefined;
          }
          if (action === "exchange" && data.verification) {
            const check = data.verification;
            if (!data.methods[check.provider] || !check.email || !check.challenge) throw new Error("Invalid email confirmation.");
            verification = check;
          }
          if (data.mfa) {
            if (!data.mfa.ticket || data.session) throw new Error("Invalid second factor request.");
            secondFactor = data.mfa.ticket;
          }
          const incomplete = !!(data.mfa || data.verification);
          if (action !== "session" && !incomplete) directUser = data.session?.user.id;
          update({
            session: incomplete ? current.session : data.session, methods: data.methods, branding: data.branding,
            canSignInWithParent,
            verificationEmail: verification?.email ?? null, verificationProvider: verification?.provider,
            requiresMfa: !!secondFactor, isLoading: false, error: null,
          });
          if (incomplete) return null;
          if (action !== "session") channel?.postMessage("changed");
        }
        return current.session;
      } catch (err) {
        if (version === revision) {
          const expired = !current.session || current.session.expiresAt <= Date.now() || current.session.user.provider === "sso";
          const rejected = action === "session" && err instanceof AndromedusError && [401, 403].includes(err.status);
          if (action === "mfa-verify") {
            secondFactor = undefined;
            update({ ...current, requiresMfa: false });
          }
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
      const link = magicReturn(magicKey);
      const start = async () => {
        if (link === undefined) return run("session", {}, startGuest);
        try {
          if (!link) throw new Error("Open the link in the browser that requested it.");
          const session = await run("verify-magic", link);
          forgetMagic();
          return session;
        } catch (err) {
          await run("session");
          update({ ...current, error: asError(err) });
          throw err;
        }
      };
      const attempt = start().finally(() => { if (pending === attempt) pending = undefined; });
      pending = attempt;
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
      for (const stop of frames) stop();
      if ((pending || embedded) && typeof window !== "undefined" && window.parent && window.parent !== window) {
        revision++;
        handshake?.abort();
        pending = undefined;
      }
      channel?.close();
      channel = undefined;
      if (typeof window !== "undefined") {
        window.removeEventListener("pageshow", show);
        document.removeEventListener("visibilitychange", resume);
      }
    };
  }

  function forgetMagic() {
    try { window.localStorage.removeItem(magicKey); } catch { /* Browser storage disabled. */ }
  }

  function cancelSignIn() {
    popup?.abort();
    if (verification || secondFactor) {
      verification = undefined;
      secondFactor = undefined;
      update({ ...current, verificationEmail: null, verificationProvider: undefined, requiresMfa: false });
    }
  }

  async function interactive<T>(work: (signal: AbortSignal) => Promise<T>) {
    popup?.abort();
    const controller = popup = new AbortController();
    try { return await work(controller.signal); }
    finally { if (popup === controller) popup = undefined; }
  }

  function signInWithSocial(provider: SocialProvider) {
    return interactive(async signal => {
      const { code } = await authPopup(new URL(path + provider, control), options.project, signal, provider);
      if (signal.aborted) return null;
      return run("exchange", { code, provider });
    });
  }

  function signInWithPassword(email: string, purpose: "password" | "password-signup" | "reset" = "password", otp?: string) {
    return interactive(async signal => {
      const url = new URL(path + "credential", control);
      url.searchParams.set("purpose", purpose);
      const { code } = await authPopup(url, options.project, signal, "password", {
        email: email.trim().toLowerCase(), key: options.publishableKey, otp: otp?.trim(),
      });
      if (signal.aborted) return null;
      return run("exchange", { code, provider: "password" });
    });
  }

  async function sendCode(address: string, purpose: MailPurpose = verification ? "social" : "email") {
    const email = address.trim().toLowerCase();
    const challenge = verification?.email === email && purpose === "social" ? verification.challenge : undefined;
    const url = new URL(path + "challenge", control);
    url.searchParams.set("purpose", purpose);
    await interactive(async signal => {
      const { code: turnstile, state } = await authPopup(url, options.project, signal, "challenge", { email });
      if (signal.aborted) throw new Error("Request cancelled.");
      const verifier = purpose === "magic" ? randomProof() : undefined;
      if (verifier) {
        // Check storage permission before sending an unusable link.
        try { window.localStorage.setItem(magicKey + ":test", "1"); window.localStorage.removeItem(magicKey + ":test"); }
        catch { throw new Error("Allow site storage to sign in with a link."); }
      }
      const result = await fetchJSON<{ ok: true }>("send-code", {
        email, purpose, challenge, turnstile, state, verifierHash: verifier ? await digest(verifier) : undefined,
      });
      if (!result.ok) throw new Error("Email request failed.");
      if (verifier && !signal.aborted) {
        window.localStorage.setItem(magicKey, JSON.stringify({ verifier, expiresAt: Date.now() + 600_000 }));
      }
    });
  }

  function signInWithPasskey() {
    return interactive(async signal => {
      const { options, ticket } = await fetchJSON<{ options: PublicKeyCredentialRequestOptionsJSON; ticket: string }>("passkey-options");
      const response = await passkey("login", options, signal);
      return signal.aborted ? null : run("passkey-login", { ticket, response });
    });
  }

  function addPasskey() {
    return interactive(async signal => {
      const { options, ticket } = await fetchJSON<{ options: PublicKeyCredentialCreationOptionsJSON; ticket: string }>("passkey-start");
      const response = await passkey("register", options, signal);
      if (!signal.aborted) await fetchJSON("passkey-register", { ticket, response });
    });
  }

  async function getToken() {
    if (current.isLoading) await restore(true);
    else if (current.session && Date.now() >= refreshAt) await restore();
    return current.session?.token ?? null;
  }

  return {
    connect,
    connectFrame,
    getSnapshot: () => current,
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => { listeners.delete(listener); };
    },
    restore,
    getToken,
    /** One authenticated public query snapshot. Never fall back to anonymous access. */
    async querySnapshot<R extends SnapshotRefs>(refs: R, args: SnapshotArgs<R>) {
      if (!options.runtimeUrl && control.origin !== "https://andromedus.dev")
        throw new Error("Set runtimeUrl for custom authentication.");
      const runtime = new URL(options.runtimeUrl ?? "https://api.andromedus.dev");
      if (runtime.protocol !== "https:" && !(runtime.protocol === "http:" &&
          ["localhost", "127.0.0.1", "[::1]"].includes(runtime.hostname))) throw new Error("Use HTTPS for snapshots.");
      const before = current.session?.user.id;
      const token = await getToken();
      const subject = current.session?.user.id;
      if (!token || !subject || (before && before !== subject))
        throw new AndromedusError("unauthorized", "A current session is required.");
      const client = createLiveClient({
        url: runtime.href,
        project: options.project, publishableKey: options.publishableKey,
        fetch: options.fetch, token, transport: "http",
      });
      try {
        const value = await client.querySnapshot(refs, args);
        if (current.session?.token !== token) throw new AndromedusError("unauthorized", "Session changed.");
        return value;
      } finally {
        client.disconnect();
      }
    },
    signInAsGuest: () => run("guest"),
    signInWithParent() {
      directUser = undefined;
      pauseParent(false);
      return run("session");
    },
    sendCode,
    sendMagicLink: (email: string) => sendCode(email, "magic"),
    verifyCode: (email: string, otp: string, purpose: "signup" | "email" | "social" = verification ? "social" : "email") =>
      run("verify-code", {
        email: email.trim().toLowerCase(), otp: otp.trim(), purpose,
        ...(purpose === "social" && verification?.email === email.trim().toLowerCase() && { challenge: verification.challenge }),
      }),
    signInWithPassword,
    signInWithSocial,
    signInWithDurango: () => signInWithSocial("durango"),
    signInWithGoogle: () => signInWithSocial("google"),
    signInWithGitHub: () => signInWithSocial("github"),
    signInWithApple: () => signInWithSocial("apple"),
    signInWithMicrosoft: () => signInWithSocial("microsoft"),
    cancelGoogle: cancelSignIn,
    cancelSignIn,
    signInWithPasskey,
    addPasskey,
    removePasskey: (id: string) => fetchJSON<{ ok: true }>("passkey-delete", { id }),
    getSecurity: () => fetchJSON<AccountSecurity>("security"),
    startMfa: () => fetchJSON<AuthenticatorSetup>("mfa-start"),
    enrollMfa: (ticket: string, factor: string) => fetchJSON<{ codes: string[] }>("mfa-enroll", { ticket, factor: factor.trim() }),
    disableMfa: (factor: string) => fetchJSON<{ ok: true }>("mfa-disable", { factor: factor.trim() }),
    verifyMfa: (factor: string) => run("mfa-verify", { ticket: secondFactor, factor: factor.trim() }),
    signOut() {
      cancelSignIn();
      forgetMagic();
      if (embedded) {
        pauseParent(true);
        directUser = undefined;
        if (current.session?.user.provider === "sso") {
          revision++;
          handshake?.abort();
          update({ ...current, session: null, isLoading: false, error: null });
          channel?.postMessage("changed");
          return Promise.resolve(null);
        }
      }
      return run("sign-out");
    },
  };
}

export type AppAuthClient = ReturnType<typeof createAppAuth>;
