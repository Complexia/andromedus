import {
  createContext, useContext, useEffect, useMemo, useRef, useState, useSyncExternalStore,
  type CSSProperties, type ReactNode,
} from "react";
import { socialNames, type SocialProvider } from "./auth-browser.js";
import { createAppAuth, hasAccountSignIn, type AccountSecurity, type AuthenticatorSetup,
  type MailPurpose, type AppAuthClient, type AppAuthOptions, type AppSession } from "./managed-auth.js";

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
  const { session, ...state } = useSyncExternalStore(client.subscribe, client.getSnapshot, client.getSnapshot);
  return {
    user: session?.user ?? null,
    isSignedIn: Boolean(session),
    ...state,
    hasAccountSignIn: hasAccountSignIn(state.methods) || !!state.canSignInWithParent,
    connectFrame: client.connectFrame,
    signInWithParent: client.signInWithParent,
    sendMagicLink: client.sendMagicLink,
    signInWithSocial: client.signInWithSocial,
    signInWithDurango: client.signInWithDurango,
    signInWithGitHub: client.signInWithGitHub,
    signInWithApple: client.signInWithApple,
    signInWithMicrosoft: client.signInWithMicrosoft,
    signInWithPassword: client.signInWithPassword,
    signInWithPasskey: client.signInWithPasskey,
    cancelSignIn: client.cancelSignIn,
    addPasskey: client.addPasskey,
    removePasskey: client.removePasskey,
    getSecurity: client.getSecurity,
    startMfa: client.startMfa,
    enrollMfa: client.enrollMfa,
    disableMfa: client.disableMfa,
    verifyMfa: client.verifyMfa,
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

function actionStyle(accent?: string): CSSProperties {
  if (!accent || !/^#[0-9a-f]{6}$/i.test(accent)) return primary;
  const light = [0.2126, 0.7152, 0.0722].reduce((sum, weight, i) => {
    const v = parseInt(accent.slice(i * 2 + 1, i * 2 + 3), 16) / 255;
    return sum + weight * (v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4);
  }, 0);
  return { ...primary, color: light > 0.179 ? "#000" : "#fff", background: accent, borderColor: accent };
}

function SocialMark({ provider }: { provider: SocialProvider }) {
  if (provider === "durango") return (
    <svg width="18" height="18" viewBox="0 0 20 20" fill="currentColor" aria-hidden>
      <path fillRule="evenodd" d="M3 2h6a8 8 0 0 1 0 16H3V2Zm4 4v8h2a4 4 0 0 0 0-8H7Z"/>
    </svg>
  );
  if (provider === "google") return <GoogleMark />;
  if (provider === "microsoft") return (
    <svg width="18" height="18" viewBox="0 0 19 19" aria-hidden>
      <path fill="#f25022" d="M0 0h9v9H0z"/><path fill="#7fba00" d="M10 0h9v9h-9z"/>
      <path fill="#00a4ef" d="M0 10h9v9H0z"/><path fill="#ffb900" d="M10 10h9v9h-9z"/>
    </svg>
  );
  if (provider === "apple") return (
    <svg width="20" height="20" viewBox="0 0 24 24" fill="currentColor" aria-hidden>
      <path d="M17.1 12.6c0-2.3 1.9-3.5 2-3.6-1.1-1.6-2.8-1.9-3.4-1.9-1.5-.2-2.8.9-3.6.9-.7 0-1.8-.9-3-.9-1.5 0-3 .9-3.8 2.3-1.6 2.8-.4 7 1.2 9.3.8 1.1 1.7 2.4 2.9 2.3 1.2 0 1.6-.7 3.1-.7s1.9.7 3.1.7c1.3 0 2.1-1.1 2.9-2.3.9-1.3 1.3-2.6 1.3-2.7-.1 0-2.7-1-2.7-3.4zM15.2 5.5c.7-.9 1.2-2 1.1-3.2-1 .1-2.3.7-3 1.6-.6.7-1.2 1.9-1.1 3.1 1.2.1 2.3-.6 3-1.5z"/>
    </svg>
  );
  return (
    <svg width="19" height="19" viewBox="0 0 24 24" fill="currentColor" aria-hidden>
      <path d="M12 .3a12 12 0 0 0-3.8 23.4c.6.1.8-.3.8-.6v-2.2c-3.3.7-4-1.4-4-1.4-.6-1.4-1.4-1.8-1.4-1.8-1.1-.8.1-.8.1-.8 1.2.1 1.8 1.3 1.8 1.3 1.1 1.8 2.8 1.3 3.5 1 .1-.7.4-1.3.8-1.6-2.7-.3-5.5-1.3-5.5-5.9 0-1.3.5-2.4 1.3-3.2-.1-.3-.6-1.5.1-3.2 0 0 1-.3 3.3 1.2a11.7 11.7 0 0 1 6 0c2.3-1.5 3.3-1.2 3.3-1.2.7 1.7.2 2.9.1 3.2.8.8 1.3 1.9 1.3 3.2 0 4.6-2.8 5.6-5.5 5.9.5.4.9 1.1.9 2.2v3.3c0 .3.2.7.8.6A12 12 0 0 0 12 .3Z"/>
    </svg>
  );
}

const formStyle: CSSProperties = { ...row, padding: 0, border: 0, margin: 0 };
const help: CSSProperties = { margin: 0, fontSize: 14, overflowWrap: "anywhere" };
const socials = Object.keys(socialNames) as SocialProvider[];

/** A provider-aware sign-in form. You can also compose your own UI with useUser(). */
export function SignIn({ className, title = "Sign in", allowGuest = true }: {
  className?: string; title?: string; allowGuest?: boolean;
}) {
  const auth = useUser();
  if (auth.isLoading) return <span role="status">Checking session…</span>;
  if (!allowGuest && auth.methods && !auth.hasAccountSignIn && !auth.error && (!auth.user || auth.user.isAnonymous)) {
    return <p role="status">This app requires an account. Its owner must enable account sign-in before you can continue.</p>;
  }
  if (auth.user && (!auth.user.isAnonymous || !auth.hasAccountSignIn)) return null;
  // Never retain an email, code or pending step across account changes.
  return <SignInForm key={auth.user?.id ?? "signed-out"} {...{ className, title, auth, allowGuest }} />;
}

function SignInForm({ className, title, auth, allowGuest }: {
  className?: string; title: string; auth: ReturnType<typeof useUser>; allowGuest: boolean;
}) {
  const { methods, user, branding } = auth;
  const [email, setEmail] = useState("");
  const [sent, setSent] = useState<MailPurpose | null>(null);
  const [mode, setMode] = useState<"login" | "signup" | "reset">("login");
  const [otp, setOtp] = useState("");
  const [factor, setFactor] = useState("");
  const [busy, setBusy] = useState("");
  const [error, setError] = useState("");
  const destination = auth.verificationEmail ?? email.trim();
  const submit = actionStyle(branding?.accent);
  const run = async (label: string, action: () => Promise<unknown>) => {
    if (busy) return;
    setError("");
    setBusy(label);
    try { await action(); } catch (err) { setError(failure(err)); } finally { setBusy(""); }
  };
  function reset(next: typeof mode = "login") {
    auth.cancelSignIn();
    setMode(next); setSent(null); setOtp(""); setFactor(""); setError("");
  }
  const send = (purpose: MailPurpose) => run("email", async () => {
    await auth.sendCode(destination, purpose);
    setSent(purpose); setOtp("");
  });
  const hasEmail = methods?.email || methods?.magic || methods?.password;
  const heading = auth.requiresMfa ? "Two-step verification" : sent ? "Check your inbox"
    : auth.verificationEmail ? "Confirm your email" : mode === "reset" ? "Reset password"
    : mode === "signup" ? "Create account" : title;
  const back = <button type="button" style={link} disabled={!!busy} onClick={() => reset()}>Back to sign-in</button>;
  const socialButtons = methods && socials.filter(provider => methods[provider]).map(provider => (
    <button key={provider} type="button" style={provider === "google" ? googleButton : {
      ...googleButton, ...(provider === "apple" || provider === "github" ? { background: "#111", color: "#fff" } : {}),
    }} disabled={!!busy} onClick={() => void run(provider, () => auth.signInWithSocial(provider))}>
      <SocialMark provider={provider} />{provider === "durango" || provider === "google" || provider === "github" ? "Continue" : "Sign in"} with {socialNames[provider]}
    </button>
  ));

  return (
    <section className={className} aria-label={title} style={{ ...row, gap: 15, maxWidth: 360, textAlign: "left", font: "15px/1.5 system-ui" }}>
      {branding?.logo && <img alt="" width="48" height="48" style={{ objectFit: "contain" }} src={branding.logo} />}
      <h2 style={{ fontSize: 24, letterSpacing: "-.04em", lineHeight: 1.2, margin: 0 }}>{heading}</h2>
      {!methods ? <button type="button" style={secondary} disabled={!!busy} onClick={() => void run("retry", auth.retry)}>Try again</button>
        : auth.requiresMfa ? (
          <form style={formStyle} onSubmit={event => {
            event.preventDefault();
            void run("factor", async () => {
              try { await auth.verifyMfa(factor); }
              finally { setFactor(""); setSent(null); setMode("login"); }
            });
          }}>
            <p style={help}>Enter the current code from your authenticator app or a recovery code.</p>
            <input style={field} aria-label="Authenticator or recovery code" autoComplete="off" required maxLength={19}
              disabled={!!busy} value={factor} onInput={event => setFactor(event.currentTarget.value)} />
            <button style={submit} disabled={!!busy}>Verify and sign in</button>{back}
          </form>
        ) : sent === "magic" ? (
          <>
            <p style={help}>If <strong>{destination}</strong> belongs to a verified account, a link will arrive shortly. Open it in this browser within 10 minutes.</p>
            {back}
          </>
        ) : sent ? (
          <form style={formStyle} onSubmit={event => {
            event.preventDefault();
            void run("verify", () => sent === "password-signup" || sent === "reset"
              ? auth.signInWithPassword(destination, sent, otp) : auth.verifyCode(destination, otp, sent));
          }}>
            <p style={help}>If this address is eligible, a six-digit code will arrive at <strong>{destination}</strong>. It expires in 5 minutes.</p>
            <input key="otp" aria-label="Sign-in code" inputMode="numeric" autoComplete="off" required
              pattern="[0-9]{6}" maxLength={6} placeholder="000000" disabled={!!busy}
              style={{ ...field, textAlign: "center", fontSize: 22, letterSpacing: ".3em" }}
              value={otp} onInput={event => setOtp(event.currentTarget.value.replace(/\D/g, ""))} />
            <button style={submit} disabled={!!busy || otp.length !== 6}>
              {sent === "password-signup" || sent === "reset" ? "Choose password" : "Verify code"}
            </button>{back}
          </form>
        ) : auth.verificationEmail ? (
          <>
            <p style={help}>Verify <strong>{destination}</strong> to finish signing in with {auth.verificationProvider && socialNames[auth.verificationProvider]}.</p>
            <button type="button" style={submit} disabled={!!busy} onClick={() => void send("social")}>Send confirmation code</button>
            {back}
          </>
        ) : (
          <>
            {mode === "login" && (
              <>
                {auth.canSignInWithParent && <button type="button" style={secondary} disabled={!!busy}
                  onClick={() => void run("parent", async () => {
                    if (!(await auth.signInWithParent())) throw new Error("Sign in on the host page or choose another method.");
                  })}>Continue with host account</button>}
                {socialButtons?.length ? <div style={{ ...row, gap: 9 }}>{socialButtons}</div> : null}
                {methods.passkey && <button type="button" style={secondary} disabled={!!busy}
                  onClick={() => void run("key", auth.signInWithPasskey)}>Sign in with a passkey</button>}
              </>
            )}
            {hasEmail && (
              <form style={formStyle} onSubmit={event => {
                event.preventDefault();
                const intent = (event.nativeEvent as SubmitEvent).submitter?.getAttribute("value");
                if (mode === "reset") void send("reset");
                else if (mode === "signup") void send(methods.password ? "password-signup" : "signup");
                else if (intent === "magic" || (!methods.email && !methods.password)) void send("magic");
                else if (intent === "email" || !methods.password) void send("email");
                else void run("password", () => auth.signInWithPassword(destination));
              }}>
                <label style={{ ...row, gap: 5, fontSize: 14, fontWeight: 500 }}>
                  Email address
                  <input key="email" type="email" autoComplete="email" required disabled={!!busy}
                    maxLength={254} placeholder="you@example.com" style={field} value={email} onInput={event => setEmail(event.currentTarget.value)} />
                </label>
                {mode === "login" ? (
                  <>
                    {methods.password && <button style={submit} disabled={!!busy}>Continue with password</button>}
                    {methods.email && <button value="email" style={methods.password ? secondary : submit} disabled={!!busy}>Email me a code</button>}
                    {methods.magic && <button value="magic" style={methods.password || methods.email ? secondary : submit} disabled={!!busy}>Email me a sign-in link</button>}
                    {(methods.email || methods.password) && <div style={{ display: "flex", justifyContent: "space-between", fontSize: 14 }}>
                      <button type="button" style={link} disabled={!!busy} onClick={() => reset("signup")}>Create account</button>
                      {methods.password && <button type="button" style={link} disabled={!!busy} onClick={() => reset("reset")}>Forgot password?</button>}
                    </div>}
                  </>
                ) : (
                  <>
                    <p style={help}>{mode === "reset" ? "We’ll send a reset code if your account has a password." : "Verify your email before creating an account."}</p>
                    <button style={submit} disabled={!!busy}>{mode === "reset" ? "Send reset code" : "Send verification code"}</button>
                    {back}
                  </>
                )}
              </form>
            )}
            {mode === "login" && allowGuest && methods.guest && !user && (
              <button type="button" style={secondary} disabled={!!busy} onClick={() => void run("guest", auth.signInAsGuest)}>Continue as guest</button>
            )}
            {!auth.hasAccountSignIn && !methods.guest && <span>Sign-in is unavailable on this origin.</span>}
          </>
        )}
      {busy && <span role="status" style={{ ...help, textAlign: "center" }}>
        {busy === "email" ? "Checking your request…" : "Signing in…"}{" "}
        {busy !== "guest" && busy !== "factor" && busy !== "parent" && <button type="button" style={link} onClick={auth.cancelSignIn}>Cancel</button>}
      </span>}
      {(error || auth.error) && <span role="alert" style={{ color: "#c4493a" }}>{error || auth.error?.message}</span>}
    </section>
  );
}

function SecurityDialog({ close }: { close: () => void }) {
  const account = useUser();
  const dialog = useRef<HTMLDialogElement>(null);
  const [security, setSecurity] = useState<AccountSecurity>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [setup, setSetup] = useState<AuthenticatorSetup>();
  const [codes, setCodes] = useState<string[]>();
  const [factor, setFactor] = useState("");
  const [disabling, setDisabling] = useState(false);
  const { getSecurity, methods } = account;
  const submit = actionStyle(account.branding?.accent);
  useEffect(() => {
    const view = dialog.current!;
    view.showModal();
    let mounted = true;
    void getSecurity().then(value => { if (mounted) setSecurity(value); }, err => { if (mounted) setError(failure(err)); });
    return () => { mounted = false; view.close(); };
  }, [getSecurity]);
  const run = async (operation: () => Promise<unknown>) => {
    if (busy) return;
    setBusy(true);
    setError("");
    try {
      await operation();
      setSecurity(await getSecurity());
    } catch (err) { setError(failure(err)); }
    finally { setBusy(false); }
  };
  function cancelSetup() { setFactor(""); setDisabling(false); setSetup(undefined); }
  return (
    <dialog ref={dialog} aria-label="Account security" onCancel={e => {
      if (codes || busy) e.preventDefault(); else close();
    }} style={{ width: "min(410px,90vw)", maxHeight: "90dvh", boxSizing: "border-box", padding: 24, borderRadius: 16,
      font: "14px/1.5 system-ui", color: "CanvasText", background: "Canvas", border: "1px solid #89919c80", boxShadow: "0 16px 80px #0003" }}>
      <div style={{ ...row, gap: 16, textAlign: "left" }}>
        <div style={{ ...row, gap: 4 }}>
          <strong style={{ fontSize: 21, letterSpacing: "-.03em" }}>Account security</strong>
          <span style={{ opacity: .75, overflowWrap: "anywhere" }}>{account.user?.email}</span>
        </div>
        {codes ? (
          <>
            <p style={help}>Save these recovery codes somewhere safe. Each works once. You won’t see them again.</p>
            <div style={{ ...row, gap: 4, userSelect: "all", font: "14px/1.5 monospace" }}>
              {codes.map(code => <code key={code}>{code}</code>)}
            </div>
            <button type="button" style={submit} disabled={busy} onClick={() => setCodes(undefined)}>I saved my codes</button>
          </>
        ) : setup || disabling ? (
          <form style={formStyle} onSubmit={event => {
            event.preventDefault();
            void run(async () => {
              try {
                if (setup) setCodes((await account.enrollMfa(setup.ticket, factor)).codes);
                else await account.disableMfa(factor);
              } finally { cancelSetup(); }
            });
          }}>
            {setup ? <>
              <p style={help}>Scan this QR code with your authenticator app, or enter the setup key manually.</p>
              <img src={setup.qr} width="198" height="198" alt="Authenticator setup code" style={{ justifySelf: "center" }} />
              <code style={{ overflowWrap: "anywhere", userSelect: "all" }}>{setup.secret}</code>
            </> : <p style={help}>Enter your current authenticator code or an unused recovery code to turn off two-step verification.</p>}
            <input required aria-label="Verification code" autoComplete="off" style={field} value={factor}
              maxLength={19} placeholder="Verification code" onInput={event => setFactor(event.currentTarget.value)} />
            <button disabled={busy} style={submit}>{setup ? "Enable two-step verification" : "Turn off two-step verification"}</button>
            <button disabled={busy} type="button" style={link} onClick={cancelSetup}>Cancel</button>
          </form>
        ) : security ? (
          <>
            {(methods?.mfa || security.mfa) && <div style={row}>
              <strong>Two-step verification</strong>
              {security.mfa ? (
                <>
                  <p style={help}>Authenticator enabled · {security.recoveryRemaining} recovery codes left</p>
                  <button type="button" disabled={busy} style={secondary} onClick={() => setDisabling(true)}>Turn off verification</button>
                </>
              ) : (
                <button type="button" disabled={busy} style={secondary} onClick={() => void run(async () => setSetup(await account.startMfa()))}>
                  Set up an authenticator
                </button>
              )}
            </div>}
            {(methods?.passkey || security.passkeys.length > 0) && <div style={row}>
              <strong>Passkeys for this site</strong>
              {security.passkeys.map(key => (
                <div key={key.id} style={{ display: "flex", justifyContent: "space-between", gap: 8 }}>
                  <span>{new Date(key.createdAt).toLocaleDateString()} · {key.id.slice(-6)}</span>
                  <button type="button" disabled={busy} style={link} onClick={() => void run(() => account.removePasskey(key.id))}>Remove</button>
                </div>
              ))}
              {methods?.passkey && <button type="button" style={secondary} disabled={busy} onClick={() => void run(account.addPasskey)}>Add a passkey</button>}
            </div>}
            {methods?.mfa || methods?.passkey || security.mfa || security.passkeys.length
              ? <small>For your protection, changes require a recent sign-in and end your other sessions.</small>
              : <p style={help}>This app hasn’t enabled passkeys or two-step verification.</p>}
          </>
        ) : !error && <span role="status">Loading security settings…</span>}
        {error && <span role="alert">{error}</span>}
        {!codes && !setup && !disabling && <button type="button" style={link} disabled={busy} onClick={close}>Close</button>}
      </div>
    </dialog>
  );
}

/** Account summary, sign-out and self-service security settings. */
export function UserButton({ className }: { className?: string }) {
  const { user, signOut } = useUser();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [editing, setEditing] = useState<string>();
  if (!user) return null;
  return (
    <span className={className} style={{ display: "inline-flex", alignItems: "center", flexWrap: "wrap", gap: 12, font: "14px/1.5 system-ui" }}>
      <span style={{ overflowWrap: "anywhere" }}>{user.isAnonymous ? "Guest" : user.provider === "sso" ? "Host account" : user.name || user.email}</span>
      <button type="button" disabled={busy} style={link} onClick={async () => {
        setBusy(true); setError(""); setEditing(undefined);
        try { await signOut(); } catch (err) { setError(failure(err)); } finally { setBusy(false); }
      }}>{busy ? "Signing out…" : "Sign out"}</button>
      {!user.isAnonymous && user.provider !== "sso" && <button type="button" style={link} disabled={busy} onClick={() => setEditing(user.id)}>Security</button>}
      {!user.isAnonymous && user.provider !== "sso" && editing === user.id && <SecurityDialog key={user.id} close={() => setEditing(undefined)} />}
      {error && <span role="alert">{error}</span>}
    </span>
  );
}
