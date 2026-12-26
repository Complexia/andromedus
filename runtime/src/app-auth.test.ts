import { expect, test } from "bun:test";
import { createHash, createHmac } from "node:crypto";
import { hostedAuth } from "./app-auth";
import { siteLabel } from "./hosting";
import type { LiveEnv } from "./types";

test("first-party auth binds the app and forwards only the matching route and scoped cookies", async () => {
  const id = crypto.randomUUID();
  const slug = "managed-" + id;
  const secret = crypto.randomUUID();
  const env = {
    DURANGO_LIVE_CONTROL_SECRET: secret,
    DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([{ id, slug, status: "active", hostedLabel: "app" }]),
  } as LiveEnv;
  const origin = "https://" + (await siteLabel(id)).replace("amd-", "amdp-") + ".durango.run";
  const suffix = createHash("sha256").update(id + ":" + origin).digest("hex").slice(0, 32);
  const cookie = "__Host-amd_session_" + suffix + "=l1:opaque";
  const otherApp = "__Host-amd_session_" + "b".repeat(32) + "=l1:other";
  let calls = 0;
  const send = (async (input, init) => {
    calls++;
    expect(String(input)).toBe("https://andromedus.dev/api/live/app-auth/" + slug + "/session");
    const h = new Headers(init?.headers);
    expect(h.get("cookie")).toBe(cookie);
    expect(h.has("authorization")).toBe(false);
    expect(h.get("origin")).toBe(origin);
    expect(h.get("x-amd-client-ip")).toBe("192.0.2.5");
    const [timestamp, proof] = h.get("x-amd-proof")!.split(".");
    const data = JSON.stringify(["amd-client-ip", timestamp, slug, "session", origin, "192.0.2.5"]);
    expect(proof).toBe(createHmac("sha256", secret).update(data).digest("hex"));
    const response = Response.json({ ok: true });
    response.headers.append("set-cookie", "admin=privileged; Max-Age=300");
    response.headers.append("set-cookie", otherApp + "; Path=/; Max-Age=600");
    response.headers.append("set-cookie", cookie + "; Path=/; Max-Age=300; HttpOnly; Secure; SameSite=None; Partitioned");
    return response;
  }) as typeof fetch;
  const req = (host = origin, from = origin, action = "session") =>
    new Request(host + "/__andromedus/auth/" + slug + "/" + action + "?ignored", {
      method: "POST", body: "{}",
      headers: {
        origin: from, "content-type": "application/json", cookie: "other=unrelated; " + otherApp + "; " + cookie,
        "x-amd-client-ip": "192.0.2.5", authorization: "Bearer unrelated",
      },
    });
  expect((await hostedAuth(req(origin, "https://other.example"), env, send)).status).toBe(403);
  expect((await hostedAuth(req("https://foreign.durango.run", "https://foreign.durango.run"), env, send)).status).toBe(403);
  expect((await hostedAuth(req(origin, origin, "sign-up"), env, send)).status).toBe(403);
  const res = await hostedAuth(req(), env, send);
  expect(res.status).toBe(200);
  expect(res.headers.getSetCookie()).toEqual([cookie + "; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=300"]);
  expect(calls).toBe(1);
  for (const action of ["security", "passkey-register", "passkey-options", "mfa-verify", "password", "verify-magic"]) {
    const forwarded = await hostedAuth(req(origin, origin, action), env, async url => {
      expect(url.endsWith("/" + action)).toBe(true);
      return Response.json({});
    });
    expect(forwarded.status).toBe(200);
  }
  for (const action of ["passkey-any", "mfa-reset", "magic-preview", "challenge", "github", "sign-up/email"]) {
    expect((await hostedAuth(req(origin, origin, action), env, send)).status).toBe(403);
  }
  const redirect = async () => Response.json({}, { status: 302 });
  expect((await hostedAuth(req(), env, redirect)).status).toBe(502);
});

test("pausing anonymous previews stops guest sign-in and refresh but still permits sign-out", async () => {
  const id = crypto.randomUUID();
  const slug = "pause-" + id;
  const env = {
    LIVE_DISABLE_ANONYMOUS_PREVIEWS: "true",
    DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([{ id, slug, status: "active", isAnonymous: true }]),
  } as LiveEnv;
  const origin = "https://" + (await siteLabel(id)).replace("amd-", "amdp-") + ".durango.run";
  const actions: string[] = [];
  const auth = (action: string) => hostedAuth(new Request(origin + "/__andromedus/auth/" + slug + "/" + action, {
    method: "POST", body: "{}", headers: { origin, "content-type": "application/json" },
  }), env, async url => {
    actions.push(url.split("/").pop()!);
    return Response.json({ session: null });
  });
  expect((await auth("guest")).status).toBe(503);
  expect((await auth("session")).status).toBe(503);
  expect((await auth("sign-out")).status).toBe(200);
  expect(actions).toEqual(["sign-out"]);
});

test("first-party auth accepts application/json with charset parameter", async () => {
  const id = crypto.randomUUID();
  const slug = "charset-" + id;
  const env = {
    DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([{ id, slug, status: "active" }]),
  } as LiveEnv;
  const origin = "https://" + (await siteLabel(id)).replace("amd-", "amdp-") + ".durango.run";
  const req = new Request(origin + "/__andromedus/auth/" + slug + "/session", {
    method: "POST",
    body: "{}",
    headers: { origin, "content-type": "application/json; charset=utf-8" },
  });
  const res = await hostedAuth(req, env, async () => Response.json({ session: null }));
  expect(res.status).toBe(200);
});
