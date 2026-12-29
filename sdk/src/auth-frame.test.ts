import { expect, test } from "bun:test";
import { askParent, trustedParents } from "./auth-frame.js";
import { createAppAuth, type AppSession } from "./managed-auth.js";

const origin = "https://host.example";
const target = "https://child.example";
const code = "c".repeat(64);
const nonce = "e".repeat(64);
const project = "puzzle";
const request = { type: "andromedus:sso:request", project, nonce };
const reply = { type: "andromedus:sso:response", project, nonce, code };
const app = { project, publishableKey: "public", authOrigin: "https://andromedus.dev" };
const methods = { guest: false, email: true, google: false };
const session = (provider: "email" | "sso" | "guest", id = "player"): AppSession => ({
  token: id + "-private", expiresAt: Date.now() + 300000,
  user: { id, provider, name: null, email: null, image: null, isAnonymous: provider === "guest" },
});
function emit(data: unknown, source: unknown, origin: string) {
  window.dispatchEvent(Object.assign(new Event("message"), { data, source, origin }));
}

async function browser(run: (parent: { postMessage(data: typeof request, to: string): void }) => Promise<void>) {
  const prior = ["window", "document"].map(key => [key, Object.getOwnPropertyDescriptor(globalThis, key)] as const);
  const host = { postMessage(_data: typeof request, _to: string) {} };
  const storage = new Map<string, string>();
  const win = Object.assign(new EventTarget(), { parent: host, location: new URL(target), localStorage: {
    getItem: (key: string) => storage.get(key) ?? null,
    setItem: (key: string, value: string) => storage.set(key, value),
    removeItem: (key: string) => storage.delete(key),
  } });
  Object.defineProperty(globalThis, "window", { value: win, configurable: true });
  Object.defineProperty(globalThis, "document", { value: new EventTarget(), configurable: true });
  try { await run(host); }
  finally {
    for (const [key, value] of prior) {
      if (value) Object.defineProperty(globalThis, key, value);
      else Reflect.deleteProperty(globalThis, key);
    }
  }
}

test("only the immediate parent can answer for the trusted origin, app and nonce", () => browser(async parent => {
  const origins = trustedParents([origin, origin, "*", "http://host.example", origin + "/", "https://*.example"]);
  expect(origins).toEqual([origin]);
  const controller = new AbortController();
  let sent!: typeof request;
  parent.postMessage = (data, to) => {
    expect(to).toBe(origin);
    expect(data).toEqual({ ...request, nonce: expect.stringMatching(/^[a-f0-9]{64}$/) });
    sent = data;
  };
  const pending = askParent(project, origins, controller.signal);
  const correct = { ...reply, nonce: sent.nonce };
  emit(correct, {}, origin);
  emit(correct, parent, "https://other.example");
  emit({ ...correct, type: request.type }, parent, origin);
  emit({ ...correct, project: "other" }, parent, origin);
  emit({ ...correct, code: "bad" }, parent, origin);
  emit(reply, parent, origin);
  controller.abort();
  expect(await pending).toBeNull();
}));

test("trusted launch reauthorizes on refresh and never restores a previous player's cookie", () => browser(async parent => {
  const sent: string[] = [];
  let refuse = false;
  parent.postMessage = data => {
    sent.push(data.nonce);
    emit({ ...reply, nonce: data.nonce, code: refuse ? null : code }, parent, origin);
  };
  const calls: string[] = [];
  let reject = false;
  const client = createAppAuth({ ...app, fetch: async (url, init) => {
    const action = String(url).split("/").pop()!;
    calls.push(action);
    if (action === "session") return Response.json({ methods, session: session("email", "old"), trustedParents: [origin] });
    expect(action).toBe("sso-redeem");
    expect(JSON.parse(String(init?.body))).toEqual({ parentOrigin: origin, nonce: sent.at(-1), code });
    if (reject) return new Response(null, { status: 403 });
    return Response.json({ methods, session: session("sso") });
  } });
  expect((await client.restore(true))?.user.provider).toBe("sso");
  expect((await client.restore())?.user.id).toBe("player");
  expect(new Set(sent).size).toBe(2);
  refuse = true;
  expect(await client.restore()).toBeNull();
  expect(await client.getToken()).toBeNull();
  refuse = false;
  reject = true;
  expect(await client.restore()).toBeNull();
  expect(calls).toEqual(["session","sso-redeem","session","sso-redeem","session","session","sso-redeem"]);
}));

test("signing out pauses SSO through reload and explicit host sign-in resumes it", () => browser(async parent => {
  let requests = 0;
  parent.postMessage = data => {
    requests++;
    emit({ ...reply, nonce: data.nonce }, parent, origin);
  };
  const create = () => createAppAuth({ ...app, fetch: async input => String(input).endsWith("/session")
    ? Response.json({ methods, session: null, trustedParents: [origin] })
    : Response.json({ methods, session: session("sso") }) });
  const client = create();
  expect((await client.restore())?.user.provider).toBe("sso");
  await client.signOut();
  expect(await client.restore()).toBeNull();
  const reloaded = create();
  expect(await reloaded.restore()).toBeNull();
  expect(requests).toBe(1);
  expect((await reloaded.signInWithParent())?.user.id).toBe("player");
  expect(requests).toBe(2);
}));

test("disconnect cancels a pending host response and ignores late messages", () => browser(async parent => {
  let start!: (data: typeof request) => void;
  const asked = new Promise<typeof request>(resolve => { start = resolve; });
  parent.postMessage = start;
  let calls = 0;
  const client = createAppAuth({ ...app, fetch: async () => {
    calls++;
    return Response.json({ methods, session: null, trustedParents: [origin] });
  } });
  const disconnect = client.connect();
  const pending = client.restore();
  const sent = await asked;
  disconnect();
  emit({ ...reply, nonce: sent.nonce }, parent, origin);
  expect(await pending).toBeNull();
  expect(calls).toBe(1);
}));

test("host replies to one mounted frame with an opaque code and rejects cross-frame messages", () => browser(async () => {
  const messages: unknown[] = [];
  const child = { postMessage: (data: unknown, to: string) => messages.push([data, to]) };
  const frame = { contentWindow: child } as unknown as HTMLIFrameElement;
  const bodies: unknown[] = [];
  const host = createAppAuth({ ...app, project: "host", fetch: async (url, init) => {
    if (String(url).endsWith("/session")) return Response.json({ methods, session: session("email") });
    expect(String(url)).toEndWith("/host/sso-authorize");
    bodies.push(JSON.parse(String(init?.body)));
    return Response.json({ code, token: "private" });
  } });
  const options = { project, origin: target };
  expect(() => host.connectFrame(frame, options)).toThrow();
  await host.restore();
  expect(() => host.connectFrame(frame, { project, origin: "*" })).toThrow();
  const stop = host.connectFrame(frame, options);
  emit(request, {}, target);
  emit(request, child, origin);
  emit({ ...request, project: "bad" }, child, target);
  emit({ ...request, nonce: "bad" }, child, target);
  expect(bodies).toHaveLength(0);
  emit(request, child, target);
  await Bun.sleep(0);
  expect(bodies).toEqual([{ project, origin: target, userId: "player", nonce }]);
  expect(messages).toEqual([[reply, target]]);
  emit(request, child, target);
  stop();
  emit(request, child, target);
  await Bun.sleep(0);
  expect(bodies).toHaveLength(2);
  expect(messages).toHaveLength(1);
}));

test("no handshake for standalone or unconfigured apps, ordinary sign-in survives refresh", () => browser(async parent => {
  let parents: string[] = [];
  let messages = 0;
  parent.postMessage = data => {
    messages++;
    emit({ ...reply, nonce: data.nonce, code: null }, parent, origin);
  };
  const client = createAppAuth({ ...app, fetch: async () =>
    Response.json({ methods, session: session("email"), trustedParents: parents }) });
  expect((await client.restore())?.user.provider).toBe("email");
  parents = [origin];
  Object.assign(window, { parent: window });
  expect((await client.restore())?.user.provider).toBe("email");
  expect(messages).toBe(0);
  Object.assign(window, { parent });
  expect(await client.restore()).toBeNull();
  expect((await client.verifyCode("person@example.com", "123456"))?.user.provider).toBe("email");
  expect((await client.restore())?.user.provider).toBe("email");
  expect(messages).toBe(1);
}));

test("an opted-out app never adopts a different player's cookie through guest fallback", () => browser(async parent => {
  parent.postMessage = data => emit({ ...reply, nonce: data.nonce, code: null }, parent, origin);
  const client = createAppAuth({ ...app, fetch: async () =>
    Response.json({ methods: { ...methods, guest: true }, session: session("email"), trustedParents: [origin] }) });
  expect(await client.restore(true)).toBeNull();
  expect(await client.signInAsGuest()).toBeNull();
}));

test("the host ignores stale launches after a player change and cannot delegate guest or SSO sessions", () => browser(async () => {
  const messages: unknown[] = [];
  const child = { postMessage: (data: unknown) => messages.push(data) };
  const frame = { contentWindow: child } as unknown as HTMLIFrameElement;
  const user = session("email");
  let calls = 0;
  const host = createAppAuth({ ...app, project: "host", fetch: async url => {
    if (String(url).endsWith("/session")) return Response.json({ methods, session: user });
    calls++;
    return Response.json({ code });
  } });
  await host.restore();
  const options = { project, origin: target };
  host.connectFrame(frame, options);
  user.user.id = "new-player";
  await host.restore();
  emit(request, child, target);
  expect(calls).toBe(0);
  for (const provider of ["guest", "sso"] as const) {
    user.user = session(provider).user;
    await host.restore();
    expect(() => host.connectFrame(frame, options)).toThrow();
  }
  expect(messages).toEqual([]);
}));
