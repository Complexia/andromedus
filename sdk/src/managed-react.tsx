import {
  createContext, useContext, useEffect, useMemo, useRef, useState, useSyncExternalStore,
  type CSSProperties, type ReactNode,
} from "react";
import { createAppAuth, type AppAuthClient, type AppAuthOptions, type AppSession } from "./managed-auth.js";

const Auth = createContext<AppAuthClient | null>(null);

export function AppAuthProvider({ project, publishableKey, mode, authOrigin, fetch, children }: AppAuthOptions & {
  children: (session: AppSession | null, client: AppAuthClient) => ReactNode;
}) {
  const transport = useRef(fetch);
  transport.current = fetch;
  const client = useMemo(() => createAppAuth({
    project, publishableKey, mode, authOrigin,
    fetch: (input, init) => (transport.current ?? globalThis.fetch)(input, init),
  }), [project, publishableKey, mode, authOrigin]);
  const { session } = useSyncExternalStore(client.subscribe, client.getSnapshot, client.getSnapshot);
  useEffect(() => client.connect(), [client]);
  return <Auth.Provider value={client}>{children(session, client)}</Auth.Provider>;
}

/** The managed account for this app. A guest has a stable id and isAnonymous = true. */
export function useUser() {
  const client = useContext(Auth);
  if (!client) throw new Error('Wrap your app in <AndromedusProvider auth="managed" ...> to use Andromedus Auth.');
  const { session, isLoading, methods, error, verificationEmail } = useSyncExternalStore(client.subscribe, client.getSnapshot, client.getSnapshot);
  return {
    user: session?.user ?? null,
    isSignedIn: Boolean(session),
    isLoading, methods, error, verificationEmail,
    signInAsGuest: client.signInAsGuest,
    sendCode: client.sendCode,
    verifyCode: client.verifyCode,
    signInWithGoogle: client.signInWithGoogle,
    cancelGoogle: client.cancelGoogle,
    signOut: client.signOut,
    retry: () => client.restore(true),
  };
}

const row: CSSProperties = { display: "grid", gap: 12 };
const field: CSSProperties = {
  width: "100%", boxSizing: "border-box", font: "inherit", color: "inherit",
  background: "transparent", borderRadius: 9, border: "1px solid #89919c80", padding: "10px 14px",
};
const secondary: CSSProperties = { ...field, cursor: "pointer", fontWeight: 500 };
const primary: CSSProperties = { ...secondary, color: "white", background: "#155646", borderColor: "#155646" };
const link: CSSProperties = { font: "inherit", padding: 0, color: "inherit", background: "none", border: 0, cursor: "pointer", textDecoration: "underline" };
const failure = (err: unknown) => err instanceof Error ? err.message : "Could not sign in.";

// Google Identity's official HTML button mark, kept inline so rendering
// the form makes no request to Google before the visitor initiates sign-in.
// https://developers.google.com/identity/branding-guidelines
function GoogleMark() {
  return (
    <svg width="20" height="20" viewBox="0 0 48 48" aria-hidden="true" style={{ flexShrink: 0 }}>
      <path fill="#EA4335" d="M24 9.5c3.54 0 6.71 1.22 9.21 3.6l6.85-6.85C35.9 2.38 30.47 0 24 0 14.62 0 6.51 5.38 2.56 13.22l7.98 6.19C12.43 13.72 17.74 9.5 24 9.5z" />
      <path fill="#4285F4" d="M46.98 24.55c0-1.57-.15-3.09-.38-4.55H24v9.02h12.94c-.58 2.96-2.26 5.48-4.78 7.18l7.73 6c4.51-4.18 7.09-10.36 7.09-17.65z" />
      <path fill="#FBBC05" d="M10.53 28.59c-.48-1.45-.76-2.99-.76-4.59s.27-3.14.76-4.59l-7.98-6.19C.92 16.46 0 20.12 0 24c0 3.88.92 7.54 2.56 10.78l7.97-6.19z" />
      <path fill="#34A853" d="M24 48c6.48 0 11.93-2.13 15.89-5.81l-7.73-6c-2.15 1.45-4.92 2.3-8.16 2.3-6.26 0-11.57-4.22-13.47-9.91l-7.98 6.19C6.51 42.62 14.62 48 24 48z" />
      <path fill="none" d="M0 0h48v48H0z" />
    </svg>
  );
}

const googleButton: CSSProperties = {
  ...secondary, display: "flex", alignItems: "center", justifyContent: "center", gap: 12,
  color: "#1f1f1f", background: "#fff", border: "1px solid #747775", padding: "10px 12px",
  fontFamily: "Roboto, Arial, sans-serif", fontSize: 14, fontWeight: 500, letterSpacing: ".25px",
};

/** A provider-aware sign-in form. You can also compose your own UI with useUser(). */
export function SignIn({ className, title = "Sign in" }: { className?: string; title?: string }) {
  const auth = useUser();
  const [email, setEmail] = useState("");
  const [emailSent, setEmailSent] = useState(false);
  const sent = !!auth.verificationEmail || emailSent;
  const destination = auth.verificationEmail ?? email;
  const [otp, setOtp] = useState("");
  const [busy, setBusy] = useState("");
  const [error, setError] = useState("");
  const { methods, user } = auth;
  const run = async (label: string, action: () => Promise<unknown>) => {
    if (busy) return;
    setError("");
    setBusy(label);
    try { await action(); } catch (err) { setError(failure(err)); } finally { setBusy(""); }
  };

  if (auth.isLoading) return <span role="status">Checking session…</span>;
  if (user && (!user.isAnonymous || (!methods?.email && !methods?.google))) return null;
  return (
    <section className={className} aria-label={title} style={{ ...row, gap: 18, maxWidth: 360, textAlign: "left", font: "15px/1.5 system-ui" }}>
      <h2 style={{ fontSize: 24, letterSpacing: "-.04em", margin: 0 }}>{sent ? "Check your inbox" : title}</h2>
      {!methods ? <button type="button" style={secondary} disabled={!!busy} onClick={() => void run("retry", auth.retry)}>Try again</button> : (
        <>
          {!sent && methods.google && (
            <button type="button" style={googleButton} disabled={!!busy && busy !== "google"}
              onClick={() => busy === "google" ? auth.cancelGoogle() : void run("google", auth.signInWithGoogle)}>
              {busy === "google" ? "Cancel Google sign-in" : <><GoogleMark />Continue with Google</>}
            </button>
          )}
          {(methods.email || auth.verificationEmail) && (
            <form style={{ ...row, padding: 0, border: 0 }} onSubmit={event => {
              event.preventDefault();
              void run("email", async () => {
                if (sent) await auth.verifyCode(destination, otp);
                else { await auth.sendCode(email); setEmailSent(true); }
              });
            }}>
              {sent ? (
                <>
                  <div style={{ overflowWrap: "anywhere" }}>
                    {auth.verificationEmail && "Confirm your email to finish Google sign-in. "}
                    Use the six-digit code sent to <strong>{destination}</strong>. It expires in 5 minutes.
                  </div>
                  {/* This shared bundle also ships on guest-only previews, which prohibit credential autofill. */}
                  <input key="otp" aria-label="Sign-in code" inputMode="numeric" autoComplete="off" required
                    pattern="[0-9]{6}" maxLength={6} placeholder="000000" disabled={!!busy}
                    style={{ ...field, textAlign: "center", fontSize: 22, letterSpacing: ".3em" }}
                    value={otp} onInput={event => setOtp(event.currentTarget.value.replace(/\D/g, ""))} />
                </>
              ) : (
                <input key="email" type="email" autoComplete="email" aria-label="Email address" required disabled={!!busy}
                  maxLength={254} placeholder="you@example.com" style={field} value={email} onChange={event => setEmail(event.target.value)} />
              )}
              <button style={primary} disabled={!!busy || (sent && otp.length !== 6)}>
                {busy === "email" ? (sent ? "Verifying…" : "Sending…") : sent ? "Verify code" : "Email me a code"}
              </button>
              {sent && (
                <button type="button" style={link} disabled={!!busy} onClick={() => {
                  if (auth.verificationEmail) auth.cancelGoogle();
                  setEmailSent(false); setOtp(""); setError("");
                }}>
                  {auth.verificationEmail ? "Back to sign-in" : "Change email or request another code"}
                </button>
              )}
            </form>
          )}
          {!sent && methods.guest && !user && (
            <button type="button" style={secondary} disabled={!!busy} onClick={() => void run("guest", auth.signInAsGuest)}>
              {busy === "guest" ? "Joining…" : "Continue as guest"}
            </button>
          )}
          {!methods.google && !methods.guest && !methods.email && <span>Sign-in is unavailable on this origin.</span>}
        </>
      )}
      {(error || auth.error) && <span role="alert" style={{ color: "#c4493a" }}>{error || auth.error?.message}</span>}
    </section>
  );
}

/** Account summary and sign-out control. */
export function UserButton({ className }: { className?: string }) {
  const { user, signOut } = useUser();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  if (!user) return null;
  return (
    <span className={className} style={{ display: "inline-flex", alignItems: "center", flexWrap: "wrap", gap: 12, font: "14px/1.5 system-ui" }}>
      <span style={{ overflowWrap: "anywhere" }}>{user.isAnonymous ? "Guest" : user.name || user.email}</span>
      <button type="button" disabled={busy} style={link} onClick={async () => {
        setBusy(true);
        setError("");
        try { await signOut(); } catch (err) { setError(failure(err)); } finally { setBusy(false); }
      }}>{busy ? "Signing out…" : "Sign out"}</button>
      {error && <span role="alert">{error}</span>}
    </span>
  );
}
