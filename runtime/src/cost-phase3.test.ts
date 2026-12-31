import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { getProjectConfig, invalidateProjectConfig } from "./config-store";
import { handleWorkerFetch, resetRouterEdgeState } from "./router";
import type { LiveEnv } from "./types";

describe("Phase 3: opt-in regional edge cache and DO locationHint", () => {
  test("unauthenticated public queries with edgeCache serve regional Cache API HITs with 0 DO calls while authenticated calls bypass it", async () => {
    resetRouterEdgeState();
    invalidateProjectConfig();
    const pubKey = "and_pk_phase3_cache";
    const secretKey = "and_sk_phase3_cache";
    const projectConfig = {
      id: "proj-p3-cache",
      limits: { maxShards: 4 },
      shardConfig: { strategy: "manual", shardCount: 2 },
      slug: "p3cache",
      status: "active",
      tier: "free",
      allowedOrigins: ["*"],
      authConfig: { mode: "open", allowAnonymous: true },
      signingSecret: "sec",
      apiKeys: [
        { id: "pk", role: "publishable", keyHash: createHash("sha256").update(pubKey).digest("hex") },
        { id: "sk", role: "server", keyHash: createHash("sha256").update(secretKey).digest("hex") },
      ],
    };

    const store = new Map<string, Response>();
    const prevCaches = (globalThis as { caches?: unknown }).caches;
    (globalThis as { caches?: unknown }).caches = {
      async open() {
        return {
          async match(req: Request) {
            const hit = store.get(req.url);
            return hit ? hit.clone() : undefined;
          },
          async put(req: Request, res: Response) {
            const copy = res.clone();
            copy.headers.set("cache-control", "public, max-age=14400");
            store.set(req.url, copy);
          },
        };
      },
    };

    let fnInvokes = 0;
    let releaseChecks = 0;
    const env = {
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([projectConfig]),
      LIVE_HUB: {
        idFromName(name: string) { return { name } as unknown as DurableObjectId; },
        get() {
          return {
            async getDeploymentReleaseRpc() {
              releaseChecks++;
              return { release: "v1", deploymentEpoch: 1 };
            },
            async fnInvokeRpc(_ctx: unknown, _kind: string, _call: unknown, user: unknown, server: boolean) {
              fnInvokes += 1;
              return {
                status: 200,
                json: JSON.stringify({ value: { rank: fnInvokes, server } }),
                cacheable: true, release: "v1",
                ...(!user && !server ? { edgeCache: { ttlSec: 5, swrSec: 30 } } : {}),
                wsActive: false,
              };
            },
          };
        },
      },
    } as unknown as LiveEnv;

    try {
      const publicCall = (suffix = "") =>
        handleWorkerFetch(
          new Request("https://api.andromedus.dev/v1/projects/p3cache/fn/query?hub=shard-1" + suffix, {
            method: "POST",
            headers: {
              "content-type": "application/json",
              "x-andromedus-publishable-key": pubKey,
            },
            body: JSON.stringify({ path: "leaderboard:top", args: { limit: 10 } }),
          }),
          env,
        );

      // 1. First public call misses regional cache, hits DO once, and caches with Cache-Control
      const first = await publicCall("&timing=1");
      expect(first.headers.has("server-timing")).toBe(false);
      expect(first.status).toBe(200);
      expect(first.headers.get("x-andromedus-cache")).toBe("MISS");
      expect(first.headers.get("cache-control")).toBe("public, max-age=5, stale-while-revalidate=30");
      expect(await first.json()).toEqual({ value: { rank: 1, server: false } });
      expect(fnInvokes).toBe(1);

      // 2. Back-to-back public call on the SAME isolate hits regional Cache API directly (not shadowed by L1)
      const sameIsolate = await publicCall();
      expect(releaseChecks).toBe(0);
      expect(sameIsolate.status).toBe(200);
      expect(sameIsolate.headers.get("x-andromedus-cache")).toBe("HIT");
      expect(sameIsolate.headers.get("cache-control")).toBe("public, max-age=5, stale-while-revalidate=30");
      expect(sameIsolate.headers.get("age")).toBe("0");
      expect(sameIsolate.headers.has("x-query-policy")).toBe(false);
      expect(await sameIsolate.json()).toEqual({ value: { rank: 1, server: false } });
      expect(fnInvokes).toBe(1);

      // 3. Cross-isolate call (after clearing isolate L1 memory) also hits regional Cache API with 0 DO calls
      resetRouterEdgeState();
      const second = await publicCall();
      expect(second.status).toBe(200);
      expect(second.headers.get("x-andromedus-cache")).toBe("HIT");
      expect(second.headers.get("cache-control")).toBe("public, max-age=5, stale-while-revalidate=30");
      expect(await second.json()).toEqual({ value: { rank: 1, server: false } });
      expect(fnInvokes).toBe(1);

      // 4. Server-authenticated caller MUST bypass the public regional cache completely
      const authed = await handleWorkerFetch(
        new Request("https://api.andromedus.dev/v1/projects/p3cache/fn/query?hub=shard-1", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${secretKey}`,
          },
          body: JSON.stringify({ path: "leaderboard:top", args: { limit: 10 } }),
        }),
        env,
      );
      expect(authed.status).toBe(200);
      expect(authed.headers.get("x-andromedus-cache")).toBeNull();
      expect(await authed.json()).toEqual({ value: { rank: 2, server: true } });
      expect(fnInvokes).toBe(2);

      // Even a provider returning expired entries cannot extend the TTL.
      for (const value of store.values()) value.headers.set("x-query-stored-at", String(Date.now() - 6000));
      expect((await publicCall()).headers.get("x-andromedus-cache")).toBe("MISS");
      expect(fnInvokes).toBe(3);

      // Timing belongs to the individual authenticated response, including
      // cache hits and mutations. It must never propagate via cached JSON.
      const timed = (kind: string, key = secretKey, optIn = true) => handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/p3cache/fn/${kind}?hub=shard-1${optIn ? "&timing=1" : ""}`, {
          method: "POST", headers: { authorization: `Bearer ${key}`, "content-type": "application/json" },
          body: JSON.stringify({ path: "tasks:test", args: {} }),
        }), env);
      for (const kind of ["query", "query", "mutation"]) {
        const response = await timed(kind);
        expect(response.status).toBe(200);
        expect(response.headers.get("server-timing")).toMatch(/config;.*auth;.*route;.*rpc;.*edge;/);
      }
      expect((await timed("query", secretKey, false)).headers.has("server-timing")).toBe(false);
      const denied = await timed("query", "and_sk_unknown");
      expect(denied.ok).toBe(false);
      expect(denied.headers.has("server-timing")).toBe(false);

      // 5. Anonymous preview projects MUST NOT use the regional Cache API so previewHub remains the single revocation point
      invalidateProjectConfig();
      const anonEnv = {
        ...env,
        DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([
          { ...projectConfig, id: "proj-p3-anon", slug: "p3anon", isAnonymous: true, expiresAt: new Date(Date.now() + 60_000).toISOString() },
        ]),
      } as unknown as LiveEnv;
      const anonRes = await handleWorkerFetch(
        new Request("https://api.andromedus.dev/v1/projects/p3anon/fn/query", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-andromedus-publishable-key": pubKey,
          },
          body: JSON.stringify({ path: "leaderboard:top", args: { limit: 10 } }),
        }),
        anonEnv,
      );
      expect(anonRes.status).toBe(200);
      expect(anonRes.headers.get("x-andromedus-cache")).toBeNull();
      expect(anonRes.headers.get("cache-control")).toBe("no-store");
    } finally {
      (globalThis as { caches?: unknown }).caches = prevCaches;
    }
  });

  test("config normalization and router pass valid DO locationHint to LIVE_HUB.get and ignore invalid hints", async () => {
    invalidateProjectConfig();
    const env = {
      DURANGO_CONTROL_PLANE_URL: "https://control.example",
      DURANGO_LIVE_CONTROL_SECRET: "secret",
    };

    const fetchImpl: typeof fetch = (async (input) => {
      const slug = String(input).split("/").pop();
      return Response.json({
        id: `proj-${slug}`,
        slug,
        status: "active",
        tier: "free",
        allowedOrigins: ["*"],
        authConfig: { mode: "open", allowAnonymous: true },
        signingSecret: "s",
        apiKeys: [],
        shardConfig: {
          strategy: "manual",
          shardCount: 1,
          locationHint: slug === "eu-app" ? "weur" : slug === "asia-app" ? "apac-se" : "invalid-region",
        },
      });
    }) as typeof fetch;

    const eu = await getProjectConfig("eu-app", env, { fetchImpl });
    const bad = await getProjectConfig("bad-app", env, { fetchImpl });
    expect((await getProjectConfig("asia-app", env, { fetchImpl }))?.shardConfig.locationHint).toBe("apac-se");
    expect(eu?.shardConfig.locationHint).toBe("weur");
    expect(bad?.shardConfig.locationHint).toBeUndefined();

    const getCalls: Array<{ id: unknown; opts: unknown }> = [];
    const pubKey = "and_pk_p3_hint";
    const routerEnv = {
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([
        {
          id: "proj-oc",
          slug: "oc-app",
          status: "active",
          tier: "free",
          allowedOrigins: ["*"],
          authConfig: { mode: "open", allowAnonymous: true },
          signingSecret: "s",
          shardConfig: { strategy: "manual", shardCount: 1, locationHint: "oc" },
          apiKeys: [{ id: "pk", role: "publishable", keyHash: createHash("sha256").update(pubKey).digest("hex") }],
        },
      ]),
      LIVE_HUB: {
        idFromName(name: string) { return { name } as unknown as DurableObjectId; },
        get(id: DurableObjectId, opts?: DurableObjectNamespaceGetDurableObjectOptions) {
          getCalls.push({ id, opts });
          return {
            async fnInvokeRpc() {
              return { status: 200, json: JSON.stringify({ value: "ok" }), wsActive: false };
            },
          };
        },
      },
    } as unknown as LiveEnv;

    const res = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/oc-app/fn/query", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-andromedus-publishable-key": pubKey,
        },
        body: JSON.stringify({ path: "ping:get", args: {} }),
      }),
      routerEnv,
    );
    expect(res.status).toBe(200);
    expect(getCalls).toHaveLength(1);
    expect(getCalls[0]!.opts).toEqual({ locationHint: "oc" });
  });
});
