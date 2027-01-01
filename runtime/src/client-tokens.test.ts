import { describe, expect, test } from "bun:test";
import { verifyJwt } from "./auth";
import { mintClientToken, CLIENT_TOKEN_MAX_TTL_SECONDS } from "./client-tokens";
import { docAccess } from "./doc-engine";
import { defaultTopicAllowed } from "./hub-core";
import type { LiveProjectAuthConfig } from "./types";

const secret = crypto.randomUUID();
const nowMs = Date.UTC(2026, 11, 21, 12, 0, 0);
const nowSec = Math.floor(nowMs / 1000);
const authConfig: LiveProjectAuthConfig = {
  mode: "hs256",
  allowAnonymous: false,
  scopedTopicPrefixes: ["todos:"],
};

describe("mintClientToken", () => {
  test("mints a token the project accepts, granting only the listed topics", async () => {
    const { token, expiresAt } = await mintClientToken(
      { authConfig, signingSecret: secret },
      { user: { id: "user_1", name: "Ada" }, topics: ["todos:list:a"], topicPrefixes: ["todos:team:t1:"] },
      nowMs,
    );
    expect(expiresAt).toBe((nowSec + 15 * 60) * 1000);
    const { user } = await verifyJwt(token, { authConfig, signingSecret: secret }, { nowSec });
    expect(user.id).toBe("user_1");
    expect(user.name).toBe("Ada");
    const allowed = (topic: string) => defaultTopicAllowed(topic, user, "hs256", false, authConfig.scopedTopicPrefixes);
    expect(allowed("todos:list:a")).toBe(true);
    expect(allowed("todos:team:t1:board")).toBe(true);
    expect(allowed("todos:list:b")).toBe(false);
    expect(allowed("user:user_1:inbox")).toBe(true);
    expect(allowed("user:user_2:inbox")).toBe(false);
  });

  test("sets the project's issuer and audience and caps the lifetime", async () => {
    const config = { ...authConfig, issuer: "https://issuer.example", audience: "app" };
    const { token, expiresAt } = await mintClientToken(
      { authConfig: config, signingSecret: secret },
      { user: { id: "u" }, expiresInSeconds: 10 * CLIENT_TOKEN_MAX_TTL_SECONDS },
      nowMs,
    );
    expect(expiresAt).toBe((nowSec + CLIENT_TOKEN_MAX_TTL_SECONDS) * 1000);
    const { user } = await verifyJwt(token, { authConfig: config, signingSecret: secret }, { nowSec });
    expect(user.id).toBe("u");
  });

  test("rejects managed identities, bad input and JWKS-only projects", async () => {
    const project = { authConfig, signingSecret: secret };
    await expect(mintClientToken(project, { user: { id: "amu_" + "a".repeat(40) } }, nowMs)).rejects.toThrow(/reserved/);
    await expect(mintClientToken(project, {}, nowMs)).rejects.toThrow(/user/);
    await expect(mintClientToken(project, { user: { id: "u" }, topics: "todos:a" }, nowMs)).rejects.toThrow(/topics/);
    await expect(mintClientToken(project, { user: { id: "u" }, topics: [""] }, nowMs)).rejects.toThrow(/topics/);
    await expect(mintClientToken(project, { user: { id: "u" }, expiresInSeconds: -1 }, nowMs)).rejects.toThrow(/positive/);
    await expect(
      mintClientToken({ authConfig: { ...authConfig, mode: "jwks" }, signingSecret: secret }, { user: { id: "u" } }, nowMs),
    ).rejects.toThrow(/HS256/);
  });

  test("grants documents, but never everyone's personal ones", async () => {
    const project = { authConfig, signingSecret: secret }, user = { id: "u" };
    const { token } = await mintClientToken(project, { user, docs: ["world/1", "user/other"], docsRead: ["board/1"], docPrefixes: ["team/", "game/7:"] }, nowMs);
    const verified = await verifyJwt(token, { authConfig, signingSecret: secret }, { nowSec });
    const access = (id: string) => docAccess(id, verified.user);
    expect(["user/u", "world/1", "user/other", "team/9", "game/7:x"].map(access)).toEqual(Array(5).fill("write"));
    expect(["board/1", "world/2", "user/third", "game/70", "teams/1"].map(access)).toEqual(["read", null, null, null, null]);
    for (const bad of [{ docs: ["world"] }, { docs: "world/1" }, { docsRead: ["/x"] }, { docPrefixes: ["world"] }, { docPrefixes: ["user/"] }, { docPrefixes: ["user/u"] }])
      await expect(mintClientToken(project, { user, ...bad }, nowMs)).rejects.toThrow();
    await expect(mintClientToken(project, { user, topics: ["todos:a"], docs: ["world/1"] }, nowMs, "jti")).rejects.toThrow(/Scoped/);
  });

  test("ignores extra claims such as iss or roles", async () => {
    const { token } = await mintClientToken(
      { authConfig, signingSecret: secret },
      { user: { id: "u", roles: ["admin"] }, claims: { iss: "https://andromedus.dev/auth" }, iss: "x" },
      nowMs,
    );
    const payload = JSON.parse(Buffer.from(token.split(".")[1]!, "base64url").toString("utf8"));
    expect(payload).toEqual({ sub: "u", iat: nowSec, exp: nowSec + 900 });
  });
});

test("hosted application claims cannot override identity or grants", async () => {
  const project = { authConfig, signingSecret: secret };
  const user = { id: "driver" };
  const claims = { room: "meadow", app: { team: "red" }, sub: "other", topics: ["forbidden"], andromedusScoped: true };
  const { token } = await mintClientToken(project, { user, claims }, nowMs);
  const verified = await verifyJwt(token, project, { nowSec });
  expect(verified.user.id).toBe(user.id);
  expect(verified.user.claims).toMatchObject({ room: "meadow", app: { team: "red" } });
  expect(verified.user.claims?.topics).toBeUndefined();
  expect(verified.user.claims?.andromedusScoped).toBeUndefined();
  for (const bad of [{room:" "}, {room:7}, {app:[]}, {app:{s:"é".repeat(512)}}]) {
    await expect(mintClientToken(project, { user, claims:bad }, nowMs)).rejects.toThrow(/claims/);
  }
  await expect(mintClientToken(project, { user, claims }, nowMs, "scoped")).rejects.toThrow(/Scoped/);
});
