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

test("code delivery trims inputs, invalid codes preserve the guest, sign-out never starts another guest", async () => {
  const requests: unknown[] = [];
  const replies = [json(grant("guest")), Response.json({ ok: true }), Response.json({ error: "Wrong code" }, { status: 400 }),
    json(grant("account", "email")), json(null)];
  const client = createAppAuth({ ...app, fetch: async (input, init) => {
    requests.push([String(input).split("/").pop(), JSON.parse(String(init?.body))]);
    return replies.shift()!;
  } });
  const email = "visitor@example.com";
  await client.restore();
  await client.sendCode(" " + email);
  await expect(client.verifyCode(email, "999999")).rejects.toThrow("Wrong code");
  expect(await client.getToken()).toBe("guest");
  expect((await client.verifyCode(email, " 123456 "))?.user.provider).toBe("email");
  await client.signOut();
  expect(await client.getToken()).toBeNull();
  expect(requests).toEqual([
    ["session", {}], ["send-code", { email }], ["verify-code", { email, otp: "999999" }],
    ["verify-code", { email, otp: "123456" }], ["sign-out", {}],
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
    expect(JSON.parse(String(init?.body))).toEqual({ code: exchange });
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
    const second = client.signInWithGoogle();
    client.cancelGoogle();
    await expect(second).rejects.toThrow("cancelled");
  } finally {
    if (prior) Object.defineProperty(globalThis, "window", prior);
    else Reflect.deleteProperty(globalThis, "window");
  }
});
