import { makeFunctionReference } from "./functions.js";
import { expect, setSystemTime, test } from "bun:test";
import { createAppAuth, type AppAuthOptions, type AppSession } from "./managed-auth.js";

const app = { project: "demo", publishableKey: "public" };
const methods = { guest: true, email: true, google: true };
const guestOnly = { guest: true, email: false, google: false };
const grant = (token: string, provider: "guest" | "email" = "guest"): AppSession => ({
  token, expiresAt: Date.now() + 300_000,
  user: { id: "user-" + provider, name: null, email: null, image: null, provider, isAnonymous: provider === "guest" },
});
const json = (session: AppSession | null, options = methods) => Response.json({ session, methods: options });

test("guests get one session and refresh once per grant, including concurrent token requests", async () => {
  const calls: string[] = [];
  const client = createAppAuth({ ...app, mode: "guest", fetch: async (url, init) => {
    calls.push(String(url));
    expect(init?.method).toBe("POST");
    expect(init?.credentials).toBe("include");
    expect(init?.redirect).toBe("error");
    expect(new Headers(init?.headers).get("x-andromedus-publishable-key")).toBe("public");
    return json(calls.length === 1 ? null : grant("token-" + calls.length));
  } });
  const base = "https://andromedus.dev/api/live/app-auth/demo/";
  try {
    const now = Date.now();
    setSystemTime(now);
    expect(await Promise.all([client.getToken(), client.getToken()])).toEqual(["token-2", "token-2"]);
    expect(calls).toEqual([base + "session", base + "guest"]);
    expect(await client.getToken()).toBe("token-2");
    setSystemTime(now + 245_000);
    expect(await Promise.all([client.getToken(), client.getToken()])).toEqual(["token-3", "token-3"]);
    expect(calls).toHaveLength(3);
    expect(client.getSnapshot().session?.user.isAnonymous).toBe(true);
  } finally { setSystemTime(); }
});

test("managed mode opens sign-in, starts guests on guest-only previews and preserves an existing account", async () => {
  const responses = [json(null), json(null, guestOnly), json(grant("visitor"), guestOnly), json(grant("account", "email"))];
  const client = createAppAuth({ ...app, mode: "managed", fetch: async () => responses.shift()! });
  expect(await client.restore(true)).toBeNull();
  expect(client.getSnapshot().methods).toEqual(methods);
  expect((await client.restore(true))?.token).toBe("visitor");
  expect((await client.restore(true))?.token).toBe("account");
  expect(client.getSnapshot().session?.user.isAnonymous).toBe(false);
  expect(responses).toHaveLength(0);
});

test("code delivery requires a bound challenge, invalid codes preserve the guest, sign-out never starts another guest", async () => {
  const requests: unknown[] = [];
  const replies = [json(grant("guest")), Response.json({ ok: true }), Response.json({ error: "Wrong code" }, { status: 400 }),
    json(grant("account", "email")), json(null)];
  const client = createAppAuth({ ...app, fetch: async (input, init) => {
    requests.push([String(input).split("/").pop(), JSON.parse(String(init?.body))]);
    return replies.shift()!;
  } });
  const email = "visitor@example.com";
  await client.restore();
  const prior = Object.getOwnPropertyDescriptor(globalThis, "window");
  const target = new EventTarget();
  let state = "";
  const popup = { close() {}, closed: false, location: { replace(url: string) {
    const params = new URL(url).searchParams;
    state = params.get("state")!;
    expect(params.get("purpose")).toBe("email");
    expect(params.get("target")).toMatch(/^[a-f0-9]{64}$/);
    expect(decodeURIComponent(url)).not.toContain(email);
    target.dispatchEvent(Object.assign(new Event("message"), {
      origin: "https://andromedus.dev", source: popup, data: { type: "andromedus:challenge", state, code: "solved" },
    }));
  } } };
  Object.defineProperty(globalThis, "window", { value: Object.assign(target, {
    location: new URL("https://app.example"), open: () => popup,
  }), configurable: true });
  try { await client.sendCode(" " + email); }
  finally {
    if (prior) Object.defineProperty(globalThis, "window", prior);
    else Reflect.deleteProperty(globalThis, "window");
  }
  await expect(client.verifyCode(email, "999999")).rejects.toThrow("Wrong code");
  expect(await client.getToken()).toBe("guest");
  expect((await client.verifyCode(email, " 123456 "))?.user.provider).toBe("email");
  await client.signOut();
  expect(await client.getToken()).toBeNull();
  expect(requests).toEqual([
    ["session", {}], ["send-code", { email, purpose: "email", turnstile: "solved", state }],
    ["verify-code", { email, purpose: "email", otp: "999999" }],
    ["verify-code", { email, purpose: "email", otp: "123456" }], ["sign-out", {}],
  ]);
});

test("a delayed restore cannot resurrect the session after sign-out", async () => {
  let release!: (response: Response) => void;
  const response = new Promise<Response>(resolve => { release = resolve; });
  const client = createAppAuth({ ...app, fetch: async input => String(input).endsWith("/session") ? response : json(null) });
  const changes: (string | null)[] = [];
  const unsubscribe = client.subscribe(() => changes.push(client.getSnapshot().session?.token ?? null));
  const loading = client.restore();
  const logout = client.signOut();
  release(json(grant("stale")));
  await Promise.all([loading, logout]);
  expect(changes).toEqual([null]);
  unsubscribe();
});

test("revoked and expired grants fail closed, transient network errors keep a still-valid grant", async () => {
  const replies = [json(grant("a")), new Response(null, { status: 503 }), new Response(null, { status: 403 }),
    json({ ...grant("bad"), expiresAt: Date.now() - 1 })];
  const client = createAppAuth({ ...app, fetch: async () => replies.shift()! });
  await client.restore();
  await expect(client.restore()).rejects.toThrow();
  expect(await client.getToken()).toBe("a");
  await expect(client.restore()).rejects.toThrow();
  expect(await client.getToken()).toBeNull();
  await expect(client.restore()).rejects.toThrow("Invalid Andromedus Auth response");
  expect(client.getSnapshot().session).toBeNull();
});

test("the client refuses ambiguous projects and nonlocal insecure authentication endpoints", () => {
  for (const bad of [{ project: "../other" }, { publishableKey: "" }, { authOrigin: "http://other.test" }]) {
    expect(() => createAppAuth({ ...app, ...bad })).toThrow();
  }
});

test("hosted requests stay first-party and Google accepts only the bound popup, origin and state", async () => {
  const prior = Object.getOwnPropertyDescriptor(globalThis, "window");
  const target = new EventTarget();
  let url: URL | undefined;
  const confirmed: unknown[] = [];
  const popup = {
    closed: false, close() { this.closed = true; },
    postMessage(message: unknown, destination: string) { confirmed.push({ message, destination }); },
  };
  const origin = "https://example.durango.run";
  const calls: string[] = [];
  const exchange = "f".repeat(64);
  const send = (state: string, source: unknown, issuer = "https://andromedus.dev") => {
    target.dispatchEvent(Object.assign(new Event("message"), {
      origin: issuer, source, data: { state, type: "andromedus:google", code: exchange },
    }));
  };
  const mock: AppAuthOptions["fetch"] = async (input, init) => {
    calls.push(String(input));
    expect(JSON.parse(String(init?.body))).toEqual({ code: exchange, provider: "google" });
    return json(grant("new"));
  };
  Object.defineProperty(globalThis, "window", { value: Object.assign(target, {
    location: new URL(origin), open: (href: string) => { url = new URL(href); return popup; },
  }), configurable: true });
  try {
    const client = createAppAuth({ ...app, fetch: mock });
    const login = client.signInWithGoogle();
    expect(url?.pathname).toBe("/api/live/app-auth/demo/google");
    expect(url?.searchParams.get("origin")).toBe(origin);
    const state = url!.searchParams.get("state")!;
    expect(state).toMatch(/^[0-9a-f]{64}$/);
    const ready = (project: string, source: unknown, proof = state, issuer = "https://andromedus.dev") =>
      target.dispatchEvent(Object.assign(new Event("message"), {
        origin: issuer, source, data: { state: proof, project, type: "andromedus:google:ready" },
      }));
    ready("other", popup);
    ready("demo", {});
    ready("demo", popup, "different");
    ready("demo", popup, state, "https://other.example");
    expect(confirmed).toEqual([]);
    ready("demo", popup);
    expect(confirmed).toEqual([{
      message: { type: "andromedus:google:confirm", state, project: "demo" },
      destination: "https://andromedus.dev",
    }]);
    send(state, {});
    send(state, popup, "https://elsewhere.example");
    send("invalid", popup);
    expect(popup.closed).toBe(false);
    send(state, popup);
    expect((await login)?.token).toBe("new");
    expect(popup.closed).toBe(true);
    expect(calls).toEqual([origin + "/__andromedus/auth/demo/exchange"]);
    popup.closed = false;
    const denied = client.signInWithGoogle();
    const fail = (proof: string) => target.dispatchEvent(Object.assign(new Event("message"), {
      origin: "https://andromedus.dev", source: popup, data: { state: proof, type: "andromedus:google:error" },
    }));
    fail(state);
    expect(popup.closed).toBe(false);
    fail(url!.searchParams.get("state")!);
    await expect(denied).rejects.toThrow("failed or was cancelled");
    expect(popup.closed).toBe(true);
    expect(calls).toHaveLength(1);
    Object.assign(target, { location: new URL("https://metaloot--garden.durango.run") });
    popup.closed = false;
    const gameLogin = client.signInWithGoogle();
    send(url!.searchParams.get("state")!, popup);
    expect((await gameLogin)?.token).toBe("new");
    expect(calls[1]).toBe("https://andromedus.dev/api/live/app-auth/demo/exchange");
    const second = client.signInWithGoogle();
    client.cancelGoogle();
    await expect(second).rejects.toThrow("cancelled");
  } finally {
    if (prior) Object.defineProperty(globalThis, "window", prior);
    else Reflect.deleteProperty(globalThis, "window");
  }
});

test("social and password popups bind provider, address and code, then require the server's MFA ticket", async () => {
  const prior = Object.getOwnPropertyDescriptor(globalThis, "window");
  const target = new EventTarget();
  const issuer = "https://andromedus.dev";
  const code = "1".repeat(64);
  const confirmation: unknown[] = [];
  const popup = {
    close() {}, closed: false,
    postMessage(details: unknown, origin: string) { confirmation.push({ details, origin }); },
  };
  let page = new URL("about:blank");
  Object.defineProperty(globalThis, "window", { value: Object.assign(target, {
    location: new URL("https://app.example"), open(href: string) { page = new URL(href); return popup; },
  }), configurable: true });
  const send = (type: string, origin = issuer) => target.dispatchEvent(Object.assign(new Event("message"), {
    source: popup, origin, data: { type: "andromedus:" + type, project: app.project, state: page.searchParams.get("state"), code },
  }));
  try {
    for (const provider of ["durango", "apple", "github", "microsoft", "password"] as const) {
      const settings = { ...methods, [provider]: true, mfa: true };
      const calls: string[] = [];
      const client = createAppAuth({ ...app, fetch: async (input, init) => {
        const action = String(input).split("/").pop()!;
        calls.push(action);
        const body = JSON.parse(String(init?.body));
        if (action === "session") return json(null, settings);
        if (action === "exchange") {
          expect(body).toEqual({ code, provider });
          return Response.json({ session: null, methods: settings, mfa: { ticket: "one-use" } });
        }
        expect(action).toBe("mfa-verify");
        expect(body).toEqual({ ticket: "one-use", factor: "123456" });
        return json(grant("verified", "email"), settings);
      } });
      const login = provider === "password" ? client.signInWithPassword("A@example.com", "reset", "111222")
        : provider === "durango" ? client.signInWithDurango() : client.signInWithSocial(provider);
      expect(page.pathname).toBe("/api/live/app-auth/demo/" + (provider === "password" ? "credential" : provider));
      if (provider === "password") {
        expect(page.href).not.toContain("example.com");
        expect(page.href).not.toContain("111222");
        send("password:ready", "https://other.example");
        expect(confirmation).toHaveLength(0);
        send("password:ready");
        expect(confirmation).toEqual([{ origin: issuer, details: {
          type: "andromedus:password:confirm", project: "demo", key: app.publishableKey,
          state: page.searchParams.get("state"), email: "a@example.com", otp: "111222",
        } }]);
      }
      send("google");
      expect(calls).toHaveLength(0);
      send(provider);
      expect(await login).toBeNull();
      expect(client.getSnapshot().requiresMfa).toBe(true);
      expect(client.getSnapshot().session).toBeNull();
      await client.restore();
      expect(client.getSnapshot().requiresMfa).toBe(true);
      expect((await client.verifyMfa(" 123456 "))?.token).toBe("verified");
      expect(client.getSnapshot().requiresMfa).toBe(false);
      expect(calls).toEqual(["exchange", "session", "mfa-verify"]);
    }
  } finally {
    if (prior) Object.defineProperty(globalThis, "window", prior);
    else Reflect.deleteProperty(globalThis, "window");
  }
});

test("magic links require the requesting browser, clear the fragment before exchange and forget the local proof", async () => {
  const prior = Object.getOwnPropertyDescriptor(globalThis, "window");
  const target = new EventTarget();
  const location = new URL("https://app.example/");
  const storage = new Map<string, string>();
  const localStorage = {
    getItem: (key: string) => storage.get(key) ?? null,
    setItem: (key: string, value: string) => storage.set(key, value),
    removeItem: (key: string) => storage.delete(key),
  };
  const history = { replaceState(_state: unknown, _title: string, url: string) { location.href = new URL(url, location).href; } };
  const token = "b".repeat(64);
  const popup = { close() {}, closed: false, location: { replace(href: string) {
    const page = new URL(href);
    expect(page.searchParams.get("purpose")).toBe("magic");
    expect(page.searchParams.get("target")).toMatch(/^[a-f0-9]{64}$/);
    expect(page.href).not.toContain("example.com");
    target.dispatchEvent(Object.assign(new Event("message"), {
      source: popup, origin: page.origin,
      data: { type: "andromedus:challenge", state: page.searchParams.get("state"), code: "widget" },
    }));
  } } };
  Object.defineProperty(globalThis, "window", { value: Object.assign(target, {
    location, history, localStorage, open: () => popup,
  }), configurable: true });
  try {
    const calls: string[] = [];
    let sent = "";
    const client = createAppAuth({ ...app, fetch: async (input, init) => {
      const action = String(input).split("/").pop()!;
      calls.push(action);
      expect(location.hash).toBe("");
      const body = JSON.parse(String(init?.body));
      if (action === "session") return json(null);
      if (action === "send-code") {
        expect(body).toMatchObject({ purpose: "magic", email: "a@example.com", turnstile: "widget" });
        expect(body.verifier).toBeUndefined();
        sent = body.verifierHash;
        return Response.json({ ok: true });
      }
      expect(action).toBe("verify-magic");
      expect(body.token).toBe(token);
      const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(body.verifier)));
      expect(Array.from(hash, v => v.toString(16).padStart(2, "0")).join("")).toBe(sent);
      return json(grant("from-link", "email"));
    } });
    location.hash = "#amd_magic=" + token;
    await expect(client.restore()).rejects.toThrow("browser that requested it");
    expect(calls).toEqual(["session"]);
    await client.sendMagicLink("A@example.com");
    expect(storage.size).toBe(1);
    expect([...storage.values()][0]).not.toContain("example.com");
    location.hash = "#amd_magic=" + token;
    expect((await client.restore())?.token).toBe("from-link");
    expect(storage.size).toBe(0);
    expect(calls).toEqual(["session", "send-code", "verify-magic"]);
  } finally {
    if (prior) Object.defineProperty(globalThis, "window", prior);
    else Reflect.deleteProperty(globalThis, "window");
  }
});

test("lazy guest-only auth waits for intent and batches public reads with the session", async () => {
  const ref = makeFunctionReference<"query", {}, number>("tasks:count");
  const paths: string[] = [];
  const auth = createAppAuth({ ...app, mode: "lazy", fetch: async (url, init) => {
    const path = String(url).split("/").pop()!;
    paths.push(path);
    if (path === "session") return json(null, guestOnly);
    if (path === "guest") return json(grant("visitor"), guestOnly);
    expect(new Headers(init?.headers).get("Authorization")).toBe("Bearer visitor");
    const body = JSON.parse(String(init?.body));
    expect(body.path).toBe("@snapshot");
    expect(body.args.calls).toHaveLength(2);
    return Response.json({value:{ a:1, b:2 }, tables:[], tableSeq:{}});
  }});
  await auth.restore(true);
  await expect(auth.querySnapshot({a:ref}, {a:{}})).rejects.toThrow("session");
  await auth.signInAsGuest();
  expect(await auth.querySnapshot({a:ref,b:ref}, {a:{},b:{}})).toEqual({a:1,b:2});
  expect(paths).toEqual(["session","guest","query"]);
});
