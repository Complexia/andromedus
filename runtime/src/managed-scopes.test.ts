import { expect, test } from "bun:test";
import { sha256Hex, verifyJwt } from "./auth";
import { buildRuntimeContext, getProjectConfig } from "./config-store";
import { applyGrant, scopedCount, scopedHub, scopedTopics, socketHub } from "./managed-scopes";
import { handleWorkerFetch } from "./router";
import type { LiveEnv, LiveProjectConfig } from "./types";

const slug = "scoped-test";
const secret = crypto.randomUUID();
const key = crypto.randomUUID();
const cfg = {
  id: "scope-project", slug, tier: "free", status: "active", signingSecret: secret,
  authConfig: { mode: "open", allowAnonymous: true }, allowedOrigins: ["https://example.com"],
  shardConfig: { strategy: "manual", shardCount: 20 },
  apiKeys: [{ id: "server", role: "server", keyHash: await sha256Hex(key) }],
};
const env = {
  DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([cfg, { ...cfg, slug: "scope-preview", isAnonymous: true }]),
  LIVE_SCOPED_HUB: {},
} as unknown as LiveEnv;
const config = (await getProjectConfig(slug, env))!;
const url = "https://api.example/scoped/v1/projects/";
function issue(body: Record<string, unknown>, project = slug, authorization = key) {
  return handleWorkerFetch(new Request(url + project + "/tokens", {
    method: "POST", headers: { authorization: "Bearer " + authorization },
    body: JSON.stringify({ user: { id: "alice" }, topics: ["team:blue:notes"], ...body }),
  }), env);
}

test("managed grant tokens are restricted to their own socket endpoint and tenant", async () => {
  const issued = await issue({});
  expect(issued.status).toBe(200);
  const { token, expiresAt, jti } = await issued.json() as { token: string; expiresAt: number; jti: string };
  await expect(verifyJwt(token, config)).rejects.toThrow("purpose");
  const { user } = await verifyJwt(token, config, { scopedRealtime: true });
  expect(user.claims?.jti).toBe(jti);
  expect(socketHub(config, user, expiresAt, Date.now())).toBe(scopedHub(config, "team:blue:other"));
  expect(() => socketHub(config, null, expiresAt, Date.now())).toThrow();
  expect(() => socketHub(config, user, expiresAt, expiresAt)).toThrow();
  expect(scopedCount(config)).toBe(4);
  expect(buildRuntimeContext(config, "scoped-0").authConfig.allowAnonymous).toBe(false);
  expect(buildRuntimeContext(config, "global").authConfig.allowAnonymous).toBe(true);
  expect((await issue({}, slug, "wrong")).status).toBe(401);
  expect((await issue({}, "scope-preview")).status).toBe(403);
  for (const body of [{ topics: [] }, { topics: ["team:blue", "team:red"] }, { topics: ["bad"] },
    { expiresInSeconds: 901 }, { topicPrefixes: ["team:"] }]) {
    expect((await issue(body)).status).toBe(400);
  }
  expect(() => scopedTopics(["team:blue", "team:blue2:notes"])).toThrow();
});

test("scoped sockets keep the origin, route, token and routing boundaries", async () => {
  const ws = (query: string, origin = "https://example.com") => handleWorkerFetch(
    new Request(url + slug + "/ws" + query, { headers: { Upgrade: "websocket", origin } }), env);
  expect((await ws("")).status).toBe(401);
  expect((await ws("", "https://other.example")).status).toBe(403);
  for (const k of ["hub", "shardKey", "topic"]) expect((await ws("?" + k + "=x")).status).toBe(400);
  expect((await handleWorkerFetch(new Request(url + slug + "/fn/query"), env)).status).toBe(404);
  expect((await handleWorkerFetch(new Request(url + slug + "/scope", { method: "POST" }), env)).status).toBe(401);
});

test("a smaller ring still revokes previous grants and every shard must acknowledge", async () => {
  const project: LiveProjectConfig = { ...config, shardConfig: { strategy: "manual", shardCount: 1 } };
  const body = { action: "revoke", bindings: ["a".repeat(64)] };
  const hubs: string[] = [];
  await applyGrant(project, body, async hub => {
    hubs.push(hub);
    return Response.json({ applied: true, highWater: 4 });
  });
  expect(hubs).toEqual(["scoped-0", "scoped-1", "scoped-2", "scoped-3"]);
  await expect(applyGrant(project, body, async hub => Response.json({ applied: hub !== "scoped-3", highWater: 4 })))
    .rejects.toThrow("acknowledgment");
});
