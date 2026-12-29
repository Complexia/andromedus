// Browser-only operations. Importing the SDK during SSR has no side effects.
const hex = (bytes: Uint8Array) => Array.from(bytes, x => x.toString(16).padStart(2, "0")).join("");
export const randomProof = () => hex(crypto.getRandomValues(new Uint8Array(32)));
export const digest = async (value: string) =>
  hex(new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(value))));

export const socialNames = { durango: "Durango", google: "Google", github: "GitHub", apple: "Apple", microsoft: "Microsoft" };
export type SocialProvider = keyof typeof socialNames;
type Flow = SocialProvider | "challenge" | "password";
type Details = { email?: string; key?: string; otp?: string };

export function authPopup(url: URL, project: string, signal: AbortSignal, flow: Flow, details: Details = {}) {
  return new Promise<{ code: string; state: string }>((resolve, reject) => {
    if (typeof window === "undefined") return reject(new Error("Open this sign-in flow in a browser."));
    const state = randomProof();
    url.searchParams.set("state", state);
    url.searchParams.set("origin", window.location.origin);
    const check = flow === "challenge";
    const title = check ? "Security check" : flow === "password" ? "Password sign-in" : socialNames[flow] + " sign-in";
    const type = "andromedus:" + flow;
    // Open synchronously inside the click, even while computing the one-way
    // recipient commitment. Email and OTP never appear in a URL.
    const popup = window.open(check ? "about:blank" : url.href, "_blank", "popup,width=500,height=660");
    if (!popup) return reject(new Error("Allow popups to continue."));
    const deadline = Date.now() + 300_000;
    const done = () => {
      clearInterval(interval);
      window.removeEventListener("message", receive);
      signal.removeEventListener("abort", cancel);
      try { popup.close(); } catch { /* Cross-origin window. */ }
    };
    const cancel = () => { done(); reject(new Error(title + " was cancelled or timed out.")); };
    const receive = (event: MessageEvent) => {
      if (event.origin !== url.origin || event.source !== popup || event.data?.state !== state) return;
      if (event.data.type === type + ":error") {
        done();
        reject(new Error(title + " failed or was cancelled. Try again."));
        return;
      }
      if (event.data.type === type + ":ready" && event.data.project === project) {
        popup.postMessage({ type: type + ":confirm", state, project, ...(flow === "password" && details) }, url.origin);
        return;
      }
      const code = event.data.code;
      if (event.data.type !== type || typeof code !== "string" ||
          !(check ? code.length > 0 && code.length <= 2048 : /^[a-f0-9]{64}$/.test(code))) return;
      if (Date.now() >= deadline) return cancel();
      done();
      resolve({ code, state });
    };
    const interval = setInterval(() => { if (popup.closed || Date.now() >= deadline) cancel(); }, 750);
    window.addEventListener("message", receive);
    signal.addEventListener("abort", cancel, { once: true });
    if (check) {
      void digest(state + ":" + details.email).then(target => {
        if (signal.aborted || popup.closed) return;
        url.searchParams.set("target", target);
        popup.location.replace(url.href);
      }).catch(cancel);
    }
  });
}

// A link only works with the verifier held by the browser which requested
// it. Strip the one-use fragment immediately, before any network request.
export function magicReturn(key: string) {
  if (typeof window === "undefined") return;
  const match = /^#amd_magic=([a-f0-9]{64})$/.exec(window.location.hash);
  if (!match) return;
  window.history.replaceState(window.history.state, "", window.location.pathname + window.location.search);
  try {
    const saved = JSON.parse(window.localStorage.getItem(key) ?? "null");
    if (saved?.expiresAt > Date.now() && /^[a-f0-9]{64}$/.test(saved.verifier)) {
      return { token: match[1], verifier: String(saved.verifier) };
    }
  } catch { /* Treat missing or blocked storage as an expired sign-in. */ }
  return null;
}

export async function passkey(kind: "register" | "login", options: PublicKeyCredentialCreationOptionsJSON | PublicKeyCredentialRequestOptionsJSON,
  signal: AbortSignal) {
  if (typeof PublicKeyCredential === "undefined" || !PublicKeyCredential.parseRequestOptionsFromJSON ||
      !PublicKeyCredential.parseCreationOptionsFromJSON || !navigator.credentials) {
    throw new Error("This browser doesn’t support passkeys. Use another sign-in method.");
  }
  const key = kind === "register"
    ? await navigator.credentials.create({ signal,
        publicKey: PublicKeyCredential.parseCreationOptionsFromJSON(options as PublicKeyCredentialCreationOptionsJSON) })
    : await navigator.credentials.get({ signal, publicKey: PublicKeyCredential.parseRequestOptionsFromJSON(options) });
  if (!(key instanceof PublicKeyCredential) || !key.toJSON) throw new Error("Passkey verification was cancelled.");
  return key.toJSON();
}
