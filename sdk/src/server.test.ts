import { describe, expect, test } from "bun:test";
import {
  AndromedusError,
  AndromedusServer,
  DurangoLiveError,
  DurangoLiveServer,
  LEGACY_WEBHOOK_SIGNATURE_HEADER,
  LEGACY_WEBHOOK_TIMESTAMP_HEADER,
  WEBHOOK_SIGNATURE_HEADER,
  WEBHOOK_TIMESTAMP_HEADER,
  anyApi,
  applyRowDiffToPaginatedPages,
  compilePostgresExtensionsSql,
  computeVectorSimilarity,
  createAndromedusServer,
  createClientToken,
  createLiveServer,
  createPostgresOutboxRelay,
  createSearchQueryBuilder,
  defineSchema,
  defineTable,
  flattenPaginatedPages,
  makeFunctionReference,
  signWebhookPayload,
  v,
  validateSchemaCompatibility,
  verifyWebhookSignature,
  type FetchLike,
  type PostgresQueryExecutor,
} from "./server.js";

interface RecordedRequest {
  url: string;
  method: string;
  headers: Record<string, string>;
  body: unknown;
}

function createMockFetch(
  responder: (req: RecordedRequest, init?: RequestInit) => Response | Promise<Response>,
) {
  const calls: RecordedRequest[] = [];
  const fetchImpl: FetchLike = async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    const method = init?.method ?? "GET";
    const headers: Record<string, string> = {};
    if (init?.headers) {
      const h = new Headers(init.headers);
      h.forEach((v, k) => {
        headers[k.toLowerCase()] = v;
      });
    }
    const rawBody = typeof init?.body === "string" ? init.body : undefined;
    const body = rawBody ? JSON.parse(rawBody) : undefined;
    const rec: RecordedRequest = { url, method, headers, body };
    calls.push(rec);
    return responder(rec, init);
  };
  return { fetchImpl, calls };
}

function jsonRes(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

describe("DurangoLiveServer", () => {
  test("resolves path-routed and subdomain-routed URLs and forwards shardKey + auth header", async () => {
    const { fetchImpl, calls } = createMockFetch(() => jsonRes({ seq: 42, delivered: 7 }));

    const pathServer = createLiveServer({
      url: "https://live.durango.sh",
      project: "my-app",
      secretKey: "dl_sec_test123",
      fetch: fetchImpl,
    });

    const pub = await pathServer.publish(
      "tasks:org_1",
      { event: "task.created", payload: { id: "t1" } },
      { shardKey: "org_1", hub: "custom-hub" },
    );
    expect(pub).toEqual({ seq: 42, delivered: 7 });
    expect(calls[0]!.url).toBe(
      "https://live.durango.sh/v1/projects/my-app/publish?hub=custom-hub&shardKey=org_1",
    );
    expect(calls[0]!.method).toBe("POST");
    expect(calls[0]!.headers["authorization"]).toBe("Bearer dl_sec_test123");
    expect(calls[0]!.body).toEqual({
      topic: "tasks:org_1",
      event: "task.created",
      payload: { id: "t1" },
      hub: "custom-hub",
      shardKey: "org_1",
    });

    const subServer = createLiveServer({
      url: "https://my-app.live.durango.sh",
      secretKey: "dl_sec_sub",
      fetch: fetchImpl,
    });
    await subServer.publish("news", { event: "ping", payload: true }, { shardKey: "k9" });
    expect(calls[1]!.url).toBe("https://my-app.live.durango.sh/publish?shardKey=k9");
    expect(calls[1]!.headers["authorization"]).toBe("Bearer dl_sec_sub");
  });

  test("covers invalidate, presence, and stats endpoints", async () => {
    const { fetchImpl, calls } = createMockFetch((req) => {
      if (req.url.includes("/invalidate")) return jsonRes({ seqs: { a: 1, b: 2 }, delivered: 3 });
      if (req.url.includes("/presence")) {
        return jsonRes({
          peers: [{ id: "p1", userId: "u1", data: { active: true }, updatedAt: 100 }],
        });
      }
      if (req.url.includes("/stats")) {
        return jsonRes({
          projectId: "proj_1",
          projectSlug: "demo",
          hub: "global",
          connections: 12,
          subscribedTopics: 4,
          topics: { feed: 12 },
          stateEntries: 8,
          pendingJobs: 2,
          pendingQueueMessages: 5,
          deadLetterMessages: 0,
          activeWorkflows: 1,
        });
      }
      return jsonRes({}, 404);
    });

    const server = createLiveServer({
      url: "https://live.durango.sh",
      project: "demo",
      secretKey: "dl_sec_1",
      fetch: fetchImpl,
    });

    const inv = await server.invalidate(["a", "b"], { shardKey: "s1" });
    expect(inv).toEqual({ seqs: { a: 1, b: 2 }, delivered: 3 });
    expect(calls[0]!.body).toEqual({ topics: ["a", "b"], shardKey: "s1" });

    const peers = await server.presence("room:1", { shardKey: "room:1" });
    expect(peers).toHaveLength(1);
    expect(calls[1]!.method).toBe("GET");
    expect(calls[1]!.url).toContain("/presence?shardKey=room%3A1&topic=room%3A1");

    const stats = await server.stats({ hub: "shard-0" });
    expect(stats.connections).toBe(12);
    expect(calls[2]!.url).toBe("https://live.durango.sh/v1/projects/demo/stats?hub=shard-0");
  });

  test("covers state, scheduler, queues, and workflows endpoints", async () => {
    const { fetchImpl, calls } = createMockFetch((req) => {
      const path = new URL(req.url).pathname;
      if (path.endsWith("/state/get")) return jsonRes({ entry: { key: "k", value: "v", version: 1, expiresAt: null, updatedAt: 1 } });
      if (path.endsWith("/state/set")) return jsonRes({ entry: { key: "k", value: 99, version: 2, expiresAt: null, updatedAt: 2 } });
      if (path.endsWith("/state/delete")) return jsonRes({ deleted: true });
      if (path.endsWith("/state/increment")) return jsonRes({ entry: { key: "cnt", value: 5, version: 5, expiresAt: null, updatedAt: 3 } });
      if (path.endsWith("/state/rate-limit")) return jsonRes({ allowed: true, count: 1, remaining: 9, resetAt: 9999 });
      if (path.endsWith("/state/log/append")) return jsonRes({ id: 1, item: { ok: true }, ts: 123 });
      if (path.endsWith("/state/log/get")) return jsonRes({ entries: [{ id: 1, item: { ok: true }, ts: 123 }] });
      if (path.endsWith("/state/list")) return jsonRes({ entries: [] });

      if (path.endsWith("/jobs/schedule")) {
        return jsonRes({
          job: {
            id: "job_1",
            name: "digest",
            payload: { n: 1 },
            runAt: 5000,
            status: "scheduled",
            attempts: 0,
            maxAttempts: 3,
            backoffMs: 1000,
            intervalMs: null,
            cron: null,
            webhookUrl: "https://hooks.example.com/live",
            lastError: null,
            createdAt: 1000,
            updatedAt: 1000,
          },
        });
      }
      if (path.endsWith("/jobs/cancel")) return jsonRes({ canceled: true });
      if (path.endsWith("/jobs/get")) return jsonRes({ job: null });
      if (path.endsWith("/jobs/list")) return jsonRes({ jobs: [] });

      if (path.endsWith("/queues/send")) return jsonRes({ id: "m1", deduplicated: false });
      if (path.endsWith("/queues/send-batch")) return jsonRes({ ids: ["m2", "m3"], deduplicated: 0 });
      if (path.endsWith("/queues/stats")) return jsonRes({ queue: "emails", pending: 2, delayed: 0, processing: 0, deadLettered: 1 });
      if (path.endsWith("/queues/dlq/list")) return jsonRes({ messages: [{ id: "d1", queue: "emails", body: {}, attempts: 3, lastError: "500", originalCreatedAt: 1, deadLetteredAt: 2 }] });
      if (path.endsWith("/queues/dlq/replay")) return jsonRes({ replayed: true });
      if (path.endsWith("/queues/dlq/replay-all")) return jsonRes({ replayed: 1 });
      if (path.endsWith("/queues/dlq/purge")) return jsonRes({ purged: 1 });

      if (path.endsWith("/workflows/create")) return jsonRes({ id: "wf_1", name: "onboard", status: "queued", error: null, wakeAt: null, waitingEventType: null, waitingStepName: null, waitingTimeoutAt: null, createdAt: 1, updatedAt: 1, completedAt: null });
      if (path.endsWith("/workflows/get")) return jsonRes({ instance: { id: "wf_1", name: "onboard", status: "running", params: { u: 1 }, steps: [], error: null, wakeAt: null, waitingEventType: null, waitingStepName: null, waitingTimeoutAt: null, createdAt: 1, updatedAt: 2, completedAt: null } });
      if (path.endsWith("/workflows/event")) return jsonRes({ accepted: true });
      if (path.endsWith("/workflows/pause")) return jsonRes({ id: "wf_1", name: "onboard", status: "paused", error: null, wakeAt: null, waitingEventType: null, waitingStepName: null, waitingTimeoutAt: null, createdAt: 1, updatedAt: 3, completedAt: null });
      if (path.endsWith("/workflows/resume")) return jsonRes({ id: "wf_1", name: "onboard", status: "running", error: null, wakeAt: null, waitingEventType: null, waitingStepName: null, waitingTimeoutAt: null, createdAt: 1, updatedAt: 4, completedAt: null });
      if (path.endsWith("/workflows/terminate")) return jsonRes({ id: "wf_1", name: "onboard", status: "terminated", error: null, wakeAt: null, waitingEventType: null, waitingStepName: null, waitingTimeoutAt: null, createdAt: 1, updatedAt: 5, completedAt: 5 });

      return jsonRes({ error: "not_found", message: `Unhandled ${path}` }, 404);
    });

    const server = createLiveServer({
      url: "https://live.durango.sh",
      project: "demo",
      secretKey: "dl_sec_all",
      fetch: fetchImpl,
    });

    // State
    expect((await server.state.get("k"))?.value).toBe("v");
    expect((await server.state.set("k", 99, { ttlMs: 5000, topic: "t", shardKey: "s1" })).value).toBe(99);
    expect(await server.state.delete("k")).toEqual({ deleted: true });
    expect((await server.state.increment("cnt", 2)).value).toBe(5);
    expect((await server.state.rateLimit("ip:1", { limit: 10, windowMs: 60_000 })).allowed).toBe(true);
    expect((await server.state.appendLog("audit", { ok: true }, { maxItems: 50 })).id).toBe(1);
    expect(await server.state.getLog("audit", { limit: 10 })).toHaveLength(1);
    expect(await server.state.list("k:")).toEqual([]);

    // Scheduler
    const j1 = await server.scheduler.runAfter(5000, "digest", { n: 1 }, { webhookUrl: "https://hooks.example.com/live" });
    expect(j1.webhookUrl).toBe("https://hooks.example.com/live");
    await server.scheduler.runAt(new Date(Date.now() + 10_000), "digest", { n: 2 });
    await server.scheduler.every(60_000, "heartbeat");
    await server.scheduler.cron("*/5 * * * *", "rollup", {}, { webhookUrl: "https://hooks.example.com/cron" });
    expect(await server.scheduler.cancel("job_1")).toEqual({ canceled: true });
    expect(await server.scheduler.get("job_1")).toBeNull();
    expect(await server.scheduler.list({ status: "scheduled" })).toEqual([]);

    // Queues
    expect(await server.queues.send("emails", { to: "a@b.com" }, { idempotencyKey: "k1", shardKey: "q1" })).toEqual({ id: "m1", deduplicated: false });
    expect(await server.queues.sendBatch("emails", [])).toEqual({ ids: [], deduplicated: 0 });
    expect(await server.queues.sendBatch("emails", [{ body: { a: 1 } }, { body: { a: 2 } }])).toEqual({ ids: ["m2", "m3"], deduplicated: 0 });
    expect((await server.queues.stats("emails")).pending).toBe(2);
    expect(await server.queues.listDeadLetters("emails")).toHaveLength(1);
    expect(await server.queues.replayDeadLetter("emails", "d1")).toBe(true);
    expect(await server.queues.replayAllDeadLetters("emails")).toEqual({ replayed: 1 });
    expect(await server.queues.purgeDeadLetters("emails")).toEqual({ purged: 1 });

    // Workflows
    expect((await server.workflows.create("onboard", { id: "wf_1", params: { u: 1 } })).status).toBe("queued");
    expect((await server.workflows.get("wf_1"))?.status).toBe("running");
    expect(await server.workflows.sendEvent("wf_1", { type: "approved", payload: { by: "admin" } })).toEqual({ accepted: true });
    expect((await server.workflows.pause("wf_1")).status).toBe("paused");
    expect((await server.workflows.resume("wf_1")).status).toBe("running");
    expect((await server.workflows.terminate("wf_1")).status).toBe("terminated");

    // Verify cron sent webhookUrl
    const cronCall = calls.find((c) => (c.body as Record<string, unknown>)?.cron === "*/5 * * * *");
    expect(cronCall).toBeDefined();
    expect((cronCall!.body as Record<string, unknown>).webhookUrl).toBe("https://hooks.example.com/cron");
  });

  test("maps HTTP errors to DurangoLiveError and handles request timeouts", async () => {
    const { fetchImpl } = createMockFetch((req) => {
      if (req.url.includes("/publish")) {
        return jsonRes({ error: "limit_exceeded", message: "Monthly quota exceeded." }, 429);
      }
      return jsonRes({ error: "unauthorized", message: "Bad API key." }, 401);
    });

    const server = createLiveServer({
      url: "https://live.durango.sh",
      project: "demo",
      secretKey: "dl_sec_bad",
      fetch: fetchImpl,
    });

    try {
      await server.publish("a", { event: "x", payload: 1 });
      throw new Error("Expected throw");
    } catch (err) {
      expect(err).toBeInstanceOf(AndromedusError);
      expect(err).toBeInstanceOf(DurangoLiveError);
      const liveErr = err as AndromedusError;
      expect(liveErr.name).toBe("AndromedusError");
      expect(liveErr.code).toBe("limit_exceeded");
      expect(liveErr.status).toBe(429);
      expect(liveErr.message).toBe("Monthly quota exceeded.");
    }

    // Timeout test
    const slowFetch: FetchLike = (_input, init) =>
      new Promise((_resolve, reject) => {
        init?.signal?.addEventListener("abort", () => {
          const e = new Error("Aborted");
          e.name = "AbortError";
          reject(e);
        });
      });

    const slowServer = createLiveServer({
      url: "https://live.durango.sh",
      project: "demo",
      secretKey: "dl_sec_1",
      fetch: slowFetch,
      timeoutMs: 25,
    });

    try {
      await slowServer.stats();
      throw new Error("Expected timeout");
    } catch (err) {
      expect(err).toBeInstanceOf(AndromedusError);
      expect(err).toBeInstanceOf(DurangoLiveError);
      expect((err as AndromedusError).name).toBe("AndromedusError");
      expect((err as AndromedusError).code).toBe("timeout");
    }

    // Verify primary AndromedusServer and legacy DurangoLiveServer alias share identity & error messages
    expect(DurangoLiveServer).toBe(AndromedusServer);
    expect(createLiveServer).toBe(createAndromedusServer);
    expect(() => new AndromedusServer({ url: "https://api.andromedus.dev", secretKey: "" })).toThrow(
      "AndromedusServer requires a non-empty `secretKey`.",
    );
    expect(() => new AndromedusServer({ url: "", secretKey: "and_sec_1" })).toThrow(
      "AndromedusServer requires a non-empty `url`.",
    );
  });

  test("forwards expectedVersion on state.set and maps 409 conflict to DurangoLiveError", async () => {
    let callIdx = 0;
    const { fetchImpl, calls } = createMockFetch(() => {
      callIdx += 1;
      if (callIdx === 1) {
        return jsonRes({ entry: { key: "lock:1", value: { owner: "a" }, version: 1, expiresAt: null, updatedAt: 100 } });
      }
      return jsonRes({ error: "conflict", message: "Version mismatch." }, 409);
    });

    const server = createLiveServer({
      url: "https://api.andromedus.dev",
      project: "demo",
      secretKey: "dl_sec_cas",
      fetch: fetchImpl,
    });

    const created = await server.state.set("lock:1", { owner: "a" }, { expectedVersion: 0, ttlMs: 5_000 });
    expect(created.version).toBe(1);
    expect(calls[0]!.body).toEqual({
      key: "lock:1",
      value: { owner: "a" },
      ttlMs: 5_000,
      expectedVersion: 0,
    });

    try {
      await server.state.set("lock:1", { owner: "b" }, { expectedVersion: 0 });
      throw new Error("Expected conflict error");
    } catch (err) {
      expect(err).toBeInstanceOf(DurangoLiveError);
      const liveErr = err as DurangoLiveError;
      expect(liveErr.code).toBe("conflict");
      expect(liveErr.status).toBe(409);
      expect(liveErr.message).toBe("Version mismatch.");
    }
    expect(calls[1]!.body).toEqual({
      key: "lock:1",
      value: { owner: "b" },
      expectedVersion: 0,
    });
  });
});

describe("createClientToken", () => {
  test("mints a cryptographically valid HS256 JWT verifiable with Web Crypto", async () => {
    const secret = ["hs256", "fixture", "key", "256bits"].join("-");
    const nowSec = 1_750_000_000;
    const token = await createClientToken({
      secret,
      user: {
        id: "user_42",
        email: "ada@example.com",
        name: "Ada Lovelace",
        image: "https://example.com/ada.png",
        roles: ["admin"],
      },
      expiresInSeconds: 1800,
      issuer: "https://auth.example.com",
      audience: "durango-live",
      claims: { orgId: "org_9" },
      nowSeconds: nowSec,
    });

    const parts = token.split(".");
    expect(parts).toHaveLength(3);

    const decodeB64Url = (s: string) => {
      const b64 = s.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (s.length % 4)) % 4);
      return JSON.parse(atob(b64));
    };

    const header = decodeB64Url(parts[0]!);
    const payload = decodeB64Url(parts[1]!);

    expect(header).toEqual({ alg: "HS256", typ: "JWT" });
    expect(payload).toMatchObject({
      sub: "user_42",
      email: "ada@example.com",
      name: "Ada Lovelace",
      picture: "https://example.com/ada.png",
      image: "https://example.com/ada.png",
      roles: ["admin"],
      iss: "https://auth.example.com",
      aud: "durango-live",
      orgId: "org_9",
      iat: nowSec,
      exp: nowSec + 1800,
    });

    // Verify HMAC-SHA256 signature using Web Crypto
    const key = await crypto.subtle.importKey(
      "raw",
      new TextEncoder().encode(secret),
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["verify"],
    );
    const sigB64 = parts[2]!.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (parts[2]!.length % 4)) % 4);
    const sigBinary = atob(sigB64);
    const sigBytes = new Uint8Array(sigBinary.length);
    for (let i = 0; i < sigBinary.length; i++) sigBytes[i] = sigBinary.charCodeAt(i);

    const valid = await crypto.subtle.verify(
      "HMAC",
      key,
      sigBytes,
      new TextEncoder().encode(`${parts[0]}.${parts[1]}`),
    );
    expect(valid).toBe(true);
  });
});

describe("verifyWebhookSignature", () => {
  test("verifies valid signatures and rejects tampered, wrong-secret, or expired webhooks", async () => {
    const secret = ["whsec", "fixture", "1234567890"].join("_");
    const nowMs = 1_750_000_000_000;
    const tsSec = Math.floor(nowMs / 1000);
    const rawBody = JSON.stringify({ event: "job.execute", jobId: "j_1", payload: { ok: true } });

    const sigHeader = await signWebhookPayload({ secret, timestamp: tsSec, rawBody });
    expect(sigHeader.startsWith("v1=")).toBe(true);

    // 1. Valid separate headers
    expect(
      await verifyWebhookSignature({
        secret,
        signatureHeader: sigHeader,
        timestampHeader: String(tsSec),
        rawBody,
        nowMs,
      }),
    ).toBe(true);

    // 2. Valid combined `t=...,v1=...` header
    expect(
      await verifyWebhookSignature({
        secret,
        signatureHeader: `t=${tsSec},${sigHeader}`,
        rawBody,
        nowMs,
      }),
    ).toBe(true);

    // 3. Valid millisecond timestamp
    const msSig = await signWebhookPayload({ secret, timestamp: nowMs, rawBody });
    expect(
      await verifyWebhookSignature({
        secret,
        signatureHeader: msSig,
        timestampHeader: String(nowMs),
        rawBody,
        nowMs,
      }),
    ).toBe(true);

    // 4. Tampered body fails
    expect(
      await verifyWebhookSignature({
        secret,
        signatureHeader: sigHeader,
        timestampHeader: String(tsSec),
        rawBody: rawBody.replace("j_1", "j_2"),
        nowMs,
      }),
    ).toBe(false);

    // 5. Wrong secret fails
    expect(
      await verifyWebhookSignature({
        secret: "whsec_wrong",
        signatureHeader: sigHeader,
        timestampHeader: String(tsSec),
        rawBody,
        nowMs,
      }),
    ).toBe(false);

    // 6. Expired timestamp beyond maxSkewSeconds fails
    expect(
      await verifyWebhookSignature({
        secret,
        signatureHeader: sigHeader,
        timestampHeader: String(tsSec),
        rawBody,
        maxSkewSeconds: 60,
        nowMs: nowMs + 120_000,
      }),
    ).toBe(false);

    // 7. Missing / malformed headers fail cleanly
    expect(
      await verifyWebhookSignature({
        secret,
        signatureHeader: null,
        timestampHeader: String(tsSec),
        rawBody,
        nowMs,
      }),
    ).toBe(false);
  });

  test("resolves X-Andromedus-* and legacy X-Durango-Live-* headers case-insensitively from Headers and plain objects", async () => {
    expect(WEBHOOK_SIGNATURE_HEADER).toBe("X-Andromedus-Signature");
    expect(WEBHOOK_TIMESTAMP_HEADER).toBe("X-Andromedus-Timestamp");
    expect(LEGACY_WEBHOOK_SIGNATURE_HEADER).toBe("X-Durango-Live-Signature");
    expect(LEGACY_WEBHOOK_TIMESTAMP_HEADER).toBe("X-Durango-Live-Timestamp");

    const secret = ["whsec", "dual", "header", "test"].join("_");
    const nowMs = 1_750_000_000_000;
    const tsSec = Math.floor(nowMs / 1000);
    const rawBody = JSON.stringify({ event: "queue.batch", messages: [{ id: "m1" }] });
    const sig = await signWebhookPayload({ secret, timestamp: tsSec, rawBody });

    // 1. Web Headers with primary X-Andromedus-* headers
    const andromedusHeaders = new Headers({
      "X-Andromedus-Signature": sig,
      "X-Andromedus-Timestamp": String(tsSec),
    });
    expect(
      await verifyWebhookSignature({
        secret,
        headers: andromedusHeaders,
        rawBody,
        nowMs,
      }),
    ).toBe(true);

    // 2. Web Headers with legacy X-Durango-Live-* headers
    const legacyHeaders = new Headers({
      "X-Durango-Live-Signature": sig,
      "X-Durango-Live-Timestamp": String(tsSec),
    });
    expect(
      await verifyWebhookSignature({
        secret,
        headers: legacyHeaders,
        rawBody,
        nowMs,
      }),
    ).toBe(true);

    // 3. Plain Record with mixed/lowercase X-Andromedus-* headers
    expect(
      await verifyWebhookSignature({
        secret,
        headers: {
          "x-andromedus-signature": sig,
          "X-ANDROMEDUS-TIMESTAMP": String(tsSec),
        },
        rawBody,
        nowMs,
      }),
    ).toBe(true);

    // 4. Plain Record with mixed/lowercase legacy X-Durango-Live-* headers
    expect(
      await verifyWebhookSignature({
        secret,
        headers: {
          "x-durango-live-signature": sig,
          "X-DURANGO-LIVE-TIMESTAMP": String(tsSec),
        },
        rawBody,
        nowMs,
      }),
    ).toBe(true);

    // 5. Prefers X-Andromedus-* over legacy X-Durango-Live-* when both are present
    expect(
      await verifyWebhookSignature({
        secret,
        headers: {
          "X-Durango-Live-Signature": "v1=0000000000000000000000000000000000000000000000000000000000000000",
          "X-Durango-Live-Timestamp": "1",
          "x-andromedus-signature": sig,
          "x-andromedus-timestamp": String(tsSec),
        },
        rawBody,
        nowMs,
      }),
    ).toBe(true);

    // 6. Fails cleanly when headers object lacks signature headers
    expect(
      await verifyWebhookSignature({
        secret,
        headers: { "content-type": "application/json" },
        rawBody,
        nowMs,
      }),
    ).toBe(false);
  });
});

describe("AndromedusServer Phase 2 namespaces (fn, schema, manifest, db)", () => {
  test("covers live.fn.query, mutation, action, manifest, and logs", async () => {
    const { fetchImpl, calls } = createMockFetch((req) => {
      const path = new URL(req.url).pathname;
      if (path.endsWith("/fn/query")) {
        return jsonRes({ value: [{ _id: "t1", title: "Alpha" }], tables: ["tasks"] });
      }
      if (path.endsWith("/fn/mutation")) {
        return jsonRes({ value: { _id: "t2" }, invalidatedTables: ["tasks"] });
      }
      if (path.endsWith("/fn/action")) {
        return jsonRes({ value: { ok: true } });
      }
      if (path.endsWith("/fn/manifest")) {
        return jsonRes({ version: "v1", functions: ["tasks:list", "tasks:create"] });
      }
      if (path.endsWith("/fn/logs")) {
        return jsonRes({
          logs: [
            { id: "log_1", path: "tasks:list", kind: "query", status: "ok", durationMs: 3, ts: 1000 },
          ],
        });
      }
      return jsonRes({ error: "not_found" }, 404);
    });

    const live = createAndromedusServer({
      url: "https://api.andromedus.dev",
      project: "acme",
      secretKey: "and_sec_phase2",
      fetch: fetchImpl,
    });

    const listTasks = makeFunctionReference<
      "query",
      { roomId: string },
      Array<{ _id: string; title: string }>
    >("tasks:list");
    const createTask = makeFunctionReference<"mutation", { title: string }, { _id: string }>(
      "tasks:create",
    );

    const rows = await live.fn.query(listTasks, { roomId: "r1" }, { shardKey: "org_1" });
    expect(rows).toEqual([{ _id: "t1", title: "Alpha" }]);
    expect(calls[0]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/fn/query?shardKey=org_1");
    expect(calls[0]!.body).toEqual({
      path: "tasks:list",
      args: { roomId: "r1" },
      shardKey: "org_1",
    });

    const created = await live.fn.mutation(createTask, { title: "Ship" });
    expect(created).toEqual({ _id: "t2" });
    expect(calls[1]!.body).toEqual({ path: "tasks:create", args: { title: "Ship" } });

    const actRes = await live.fn.action<{ ok: boolean }>("ai:ping", { x: 1 });
    expect(actRes).toEqual({ ok: true });
    expect(calls[2]!.body).toEqual({ path: "ai:ping", args: { x: 1 } });

    // Also works with anyApi proxy
    await live.fn.query(anyApi.tasks.list, { roomId: "r2" });
    expect((calls[3]!.body as Record<string, unknown>).path).toBe("tasks:list");

    const fnManifest = await live.fn.manifest();
    expect(fnManifest).toEqual({ version: "v1", functions: ["tasks:list", "tasks:create"] });
    expect(calls[4]!.method).toBe("GET");
    expect(calls[4]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/fn/manifest");

    const logs = await live.fn.logs({ path: "tasks:list", kind: "query", limit: 25, shardKey: "org_1" });
    expect(logs).toHaveLength(1);
    expect(logs[0]!.path).toBe("tasks:list");
    expect(calls[5]!.method).toBe("GET");
    expect(calls[5]!.url).toContain("/fn/logs?shardKey=org_1&path=tasks%3Alist&kind=query&limit=25");
  });

  test("covers live.schema.get & live.schema.apply (converting SchemaDefinition and SchemaSnapshot to runtime array format)", async () => {
    const { fetchImpl, calls } = createMockFetch((req) => {
      const path = new URL(req.url).pathname;
      if (path.endsWith("/schema") && req.method === "GET") {
        return jsonRes({
          version: 2,
          snapshot: { version: 2, tables: [] },
          updatedAt: 1700000000000,
          tables: [{ name: "tasks", rowCount: 4, columns: 2, indexes: 1 }],
        });
      }
      if (path.endsWith("/schema/apply") && req.method === "POST") {
        return jsonRes({
          version: 1,
          appliedStatements: ['CREATE TABLE IF NOT EXISTS "tasks" (...)'],
          warnings: [],
          destructiveChanges: [],
          tables: ["tasks"],
        });
      }
      return jsonRes({ error: "not_found" }, 404);
    });

    const live = createAndromedusServer({
      url: "https://api.andromedus.dev",
      project: "acme",
      secretKey: "and_sec_schema",
      fetch: fetchImpl,
    });

    const schema = defineSchema({
      tasks: defineTable({
        title: v.string(),
        done: v.boolean(),
      }).index("by_done", ["done"]),
    });

    // 1. Apply from SchemaDefinition
    const appliedFromDef = await live.schema.apply(schema, { hub: "main" });
    expect(appliedFromDef.tables).toEqual(["tasks"]);
    expect(calls[0]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/schema/apply?hub=main");
    const sentBody1 = calls[0]!.body as { snapshot: { version: number; tables: unknown } };
    expect(sentBody1.snapshot.version).toBe(1);
    expect(Array.isArray(sentBody1.snapshot.tables)).toBe(true);
    expect((sentBody1.snapshot.tables as Array<{ name: string }>)[0]!.name).toBe("tasks");

    // 2. Apply from SchemaSnapshot (record map -> converted to array!)
    const snap = schema.toSnapshot();
    expect(Array.isArray(snap.tables)).toBe(false);
    await live.schema.apply(snap);
    const sentBody2 = calls[1]!.body as { snapshot: { version: number; tables: unknown } };
    expect(Array.isArray(sentBody2.snapshot.tables)).toBe(true);
    expect((sentBody2.snapshot.tables as Array<{ name: string }>)[0]!.name).toBe("tasks");

    // 3. Get schema info
    const info = await live.schema.get();
    expect(info.version).toBe(2);
    expect(info.tables[0]!.rowCount).toBe(4);
    expect(calls[2]!.method).toBe("GET");
    expect(calls[2]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/schema");
  });

  test("covers live.manifest and live.db query/mutate endpoints", async () => {
    const { fetchImpl, calls } = createMockFetch((req) => {
      const path = new URL(req.url).pathname;
      if (path.endsWith("/manifest") && req.method === "POST") {
        return jsonRes({
          version: "2026.01",
          updatedAt: 1700000001000,
          manifest: { functions: [{ path: "tasks:list", kind: "query" }] },
        });
      }
      if (path.endsWith("/manifest") && req.method === "GET") {
        return jsonRes({
          version: "2026.01",
          updatedAt: 1700000001000,
          manifest: { functions: [{ path: "tasks:list", kind: "query" }] },
        });
      }
      if (path.endsWith("/db/query") && req.method === "POST") {
        return jsonRes({
          rows: [{ _id: "t1", title: "Hello" }],
          tables: ["tasks"],
        });
      }
      if (path.endsWith("/db/mutate") && req.method === "POST") {
        return jsonRes({
          results: [{ rows: [], tables: ["tasks"] }],
          invalidatedTables: ["tasks", "stats"],
        });
      }
      return jsonRes({ error: "not_found" }, 404);
    });

    const live = createAndromedusServer({
      url: "https://api.andromedus.dev",
      project: "acme",
      secretKey: "and_sec_db",
      fetch: fetchImpl,
    });

    const setRes = await live.manifest.set(
      { functions: [{ path: "tasks:list", kind: "query" }] },
      "2026.01",
    );
    expect(setRes.version).toBe("2026.01");
    expect(calls[0]!.body).toEqual({
      manifest: { functions: [{ path: "tasks:list", kind: "query" }] },
      version: "2026.01",
    });

    const getRes = await live.manifest.get();
    expect(getRes.version).toBe("2026.01");
    expect(calls[1]!.method).toBe("GET");

    const qRes = await live.db.query<{ _id: string; title: string }>(
      "SELECT _id, title FROM tasks WHERE done = ?",
      [0],
      { shardKey: "org_1" },
    );
    expect(qRes.rows).toEqual([{ _id: "t1", title: "Hello" }]);
    expect(qRes.tables).toEqual(["tasks"]);
    expect(calls[2]!.body).toEqual({
      sql: "SELECT _id, title FROM tasks WHERE done = ?",
      params: [0],
      shardKey: "org_1",
    });

    const mRes = await live.db.mutate(
      [{ sql: "UPDATE tasks SET done = 1 WHERE _id = ?", params: ["t1"] }],
      ["stats"],
    );
    expect(mRes.invalidatedTables).toEqual(["tasks", "stats"]);
    expect(calls[3]!.body).toEqual({
      statements: [{ sql: "UPDATE tasks SET done = 1 WHERE _id = ?", params: ["t1"] }],
      invalidateTables: ["stats"],
    });
  });
});

describe("AndromedusServer Phase 3 namespaces (cdc, reactivity)", () => {
  test("covers live.cdc.ingest, live.cdc.status, and live.reactivity subscribe/unsubscribe/stats", async () => {
    const { fetchImpl, calls } = createMockFetch((req) => {
      const path = new URL(req.url).pathname;
      if (path.endsWith("/cdc/ingest") && req.method === "POST") {
        return jsonRes({
          accepted: 1,
          deduplicated: false,
          commitSeq: 42,
          matchedSubscriptions: 2,
          deltaCount: 2,
          invalidationCount: 0,
        });
      }
      if (path.endsWith("/cdc/status") && req.method === "GET") {
        return jsonRes({
          latestSeq: 42,
          cursors: [
            {
              source: "postgres_outbox",
              cursor: "42",
              lastIdempotencyKey: "pg_outbox:42-42",
              lastSeq: 42,
              updatedAt: 1700000005000,
            },
          ],
          reactivity: {
            activeSubscriptions: 3,
            indexedTables: 2,
            totalChangesProcessed: 10,
            totalDeltasPushed: 7,
            totalInvalidationsPushed: 1,
            totalSkippedNonMatching: 2,
          },
        });
      }
      if (path.endsWith("/reactivity/subscribe") && req.method === "POST") {
        return jsonRes({
          subscriptionId: "s_abc123",
          subscriptionTopic: "__fn:sub:s_abc123",
          mode: "row_list",
          tables: ["tasks"],
          expiresAt: 1700000300000,
        });
      }
      if (path.endsWith("/reactivity/unsubscribe") && req.method === "POST") {
        return jsonRes({ removed: true, subscriptionId: "s_abc123" });
      }
      if (path.endsWith("/reactivity/stats") && req.method === "GET") {
        return jsonRes({
          activeSubscriptions: 2,
          indexedTables: 1,
          totalChangesProcessed: 10,
          totalDeltasPushed: 7,
          totalInvalidationsPushed: 1,
          totalSkippedNonMatching: 2,
        });
      }
      return jsonRes({ error: "not_found" }, 404);
    });

    const live = createAndromedusServer({
      url: "https://api.andromedus.dev",
      project: "acme",
      secretKey: "and_sec_phase3",
      fetch: fetchImpl,
    });

    // 1. live.cdc.ingest
    const ingestRes = await live.cdc.ingest(
      {
        changes: [
          {
            table: "tasks",
            op: "insert",
            id: "t1",
            before: null,
            after: { _id: "t1", title: "From PG", roomId: "a" },
            ts: 1700000005000,
          },
        ],
        source: "postgres_outbox",
        cursor: "42",
        idempotencyKey: "pg_outbox:42-42",
      },
      { shardKey: "org_1" },
    );
    expect(ingestRes.accepted).toBe(1);
    expect(ingestRes.commitSeq).toBe(42);
    expect(ingestRes.deltaCount).toBe(2);
    expect(calls[0]!.method).toBe("POST");
    expect(calls[0]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/cdc/ingest?shardKey=org_1");
    expect((calls[0]!.body as Record<string, unknown>).source).toBe("postgres_outbox");

    // 2. live.cdc.status
    const statusRes = await live.cdc.status({ hub: "main" });
    expect(statusRes.latestSeq).toBe(42);
    expect(statusRes.cursors).toHaveLength(1);
    expect(statusRes.cursors[0]!.source).toBe("postgres_outbox");
    expect(statusRes.reactivity.activeSubscriptions).toBe(3);
    expect(calls[1]!.method).toBe("GET");
    expect(calls[1]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/cdc/status?hub=main");

    // 3. live.reactivity.subscribe
    const subRes = await live.reactivity.subscribe({
      fnPath: "tasks:list",
      argsKey: '{"roomId":"a"}',
      mode: "row_list",
      table: "tasks",
      readSet: [{ kind: "scan", table: "tasks", where: { roomId: "a" }, resultShape: "list" }],
    });
    expect(subRes.subscriptionId).toBe("s_abc123");
    expect(subRes.subscriptionTopic).toBe("__fn:sub:s_abc123");
    expect(calls[2]!.method).toBe("POST");
    expect(calls[2]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/reactivity/subscribe");

    // 4. live.reactivity.unsubscribe
    const unsubRes = await live.reactivity.unsubscribe("s_abc123");
    expect(unsubRes).toEqual({ removed: true, subscriptionId: "s_abc123" });
    expect(calls[3]!.method).toBe("POST");
    expect(calls[3]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/reactivity/unsubscribe");
    expect(calls[3]!.body).toEqual({ subscriptionId: "s_abc123" });

    // 5. live.reactivity.stats
    const statsRes = await live.reactivity.stats();
    expect(statsRes.activeSubscriptions).toBe(2);
    expect(statsRes.totalDeltasPushed).toBe(7);
    expect(calls[4]!.method).toBe("GET");
    expect(calls[4]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/reactivity/stats");
  });

  test("live.cdc satisfies CdcIngestTarget directly for createPostgresOutboxRelay", async () => {
    const { fetchImpl, calls } = createMockFetch((req) => {
      const path = new URL(req.url).pathname;
      if (path.endsWith("/cdc/ingest") && req.method === "POST") {
        const body = req.body as { changes: unknown[] };
        return jsonRes({
          accepted: body.changes.length,
          deduplicated: false,
          commitSeq: 101,
          matchedSubscriptions: 1,
          deltaCount: 1,
          invalidationCount: 0,
        });
      }
      return jsonRes({ error: "not_found" }, 404);
    });

    const live = createAndromedusServer({
      url: "https://api.andromedus.dev",
      project: "acme",
      secretKey: "and_sec_outbox",
      fetch: fetchImpl,
    });

    let markedSeqs: number[] = [];
    const mockDb: PostgresQueryExecutor = {
      async query<Row extends Record<string, unknown>>(sql: string, params?: readonly unknown[]) {
        if (sql.startsWith("SELECT")) {
          return {
            rows: [
              {
                seq: 101,
                table_name: "tasks",
                op: "insert",
                row_id: "t_pg_1",
                before_json: null,
                after_json: { _id: "t_pg_1", title: "Outbox row", roomId: "r1" },
                created_at: "2026-01-01T00:00:00.000Z",
              },
            ] as unknown as Row[],
          };
        }
        if (sql.startsWith("UPDATE")) {
          markedSeqs = (params?.[0] as number[]) ?? [];
          return { rows: [] };
        }
        return { rows: [] };
      },
    };

    const relay = createPostgresOutboxRelay({
      db: mockDb,
      target: live.cdc,
    });

    const flush = await relay.flushOnce();
    expect(flush.processed).toBe(1);
    expect(flush.lastSeq).toBe(101);
    expect(flush.idempotencyKey).toBe("pg_outbox:101-101");
    expect(markedSeqs).toEqual([101]);
    expect(calls).toHaveLength(1);
    expect(calls[0]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/cdc/ingest");
    const sent = calls[0]!.body as {
      source: string;
      cursor: string;
      idempotencyKey: string;
      changes: Array<{ table: string; op: string; id: string }>;
    };
    expect(sent.source).toBe("postgres_outbox");
    expect(sent.cursor).toBe("101");
    expect(sent.idempotencyKey).toBe("pg_outbox:101-101");
    expect(sent.changes[0]!.table).toBe("tasks");
    expect(sent.changes[0]!.id).toBe("t_pg_1");
  });
});

describe("AndromedusServer Phase 4 namespaces (schema history/fencing, search/vector, storage, snapshots, external workflows)", () => {
  test("covers live.schema.apply with expectedVersion & allowBreaking and live.schema.history", async () => {
    const { fetchImpl, calls } = createMockFetch((req) => {
      const path = new URL(req.url).pathname;
      if (path.endsWith("/schema/apply") && req.method === "POST") {
        return jsonRes({
          version: 3,
          appliedStatements: ['ALTER TABLE "tasks" ADD COLUMN "notes" TEXT'],
          warnings: [],
          destructiveChanges: [],
          tables: ["tasks"],
          compatibility: {
            level: "safe",
            safe: true,
            issues: [],
            breakingChanges: [],
            backfillColumns: [],
          },
        });
      }
      if (path.endsWith("/schema/history") && req.method === "GET") {
        return jsonRes({
          history: [
            {
              version: 3,
              appliedAt: 1700000003000,
              level: "safe",
              statements: ['ALTER TABLE "tasks" ADD COLUMN "notes" TEXT'],
              warnings: [],
              snapshot: { version: 3, tables: [] },
            },
            {
              version: 2,
              appliedAt: 1700000002000,
              level: "requires_backfill",
              statements: ['ALTER TABLE "tasks" ADD COLUMN "priority" INTEGER NOT NULL DEFAULT 0'],
              warnings: [],
              snapshot: { version: 2, tables: [] },
            },
          ],
        });
      }
      return jsonRes({ error: "not_found" }, 404);
    });

    const live = createAndromedusServer({
      url: "https://api.andromedus.dev",
      project: "acme",
      secretKey: "and_sec_p4",
      fetch: fetchImpl,
    });

    const schema = defineSchema({
      tasks: defineTable({ title: v.string(), notes: v.optional(v.string()) }),
    });

    const applied = await live.schema.apply(schema, {
      expectedVersion: 2,
      allowBreaking: true,
      shardKey: "org_1",
    });
    expect(applied.version).toBe(3);
    expect(applied.compatibility?.level).toBe("safe");
    expect(calls[0]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/schema/apply?shardKey=org_1");
    expect(calls[0]!.body).toMatchObject({
      expectedVersion: 2,
      allowBreaking: true,
      shardKey: "org_1",
    });

    const history = await live.schema.history(10, { hub: "main" });
    expect(history).toHaveLength(2);
    expect(history[0]!.version).toBe(3);
    expect(history[1]!.level).toBe("requires_backfill");
    expect(calls[1]!.method).toBe("GET");
    expect(calls[1]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/schema/history?hub=main&limit=10");
  });

  test("covers live.db.search and live.db.vectorSearch", async () => {
    const { fetchImpl, calls } = createMockFetch((req) => {
      const path = new URL(req.url).pathname;
      if (path.endsWith("/db/search") && req.method === "POST") {
        return jsonRes({
          items: [{ _id: "d1", title: "Andromedus Realtime", category: "docs" }],
          engine: "fts5",
        });
      }
      if (path.endsWith("/db/vector-search") && req.method === "POST") {
        return jsonRes({
          hits: [
            {
              _id: "d1",
              _score: 0.98,
              doc: { _id: "d1", title: "Andromedus Realtime" },
            },
          ],
        });
      }
      return jsonRes({ error: "not_found" }, 404);
    });

    const live = createAndromedusServer({
      url: "https://api.andromedus.dev",
      project: "acme",
      secretKey: "and_sec_search",
      fetch: fetchImpl,
    });

    const searchHits = await live.db.search<{ _id: string; title: string; category: string }>(
      "articles",
      {
        indexName: "search_title",
        query: "realtime",
        filter: { category: "docs" },
        limit: 5,
      },
      { shardKey: "org_1" },
    );
    expect(searchHits).toEqual([{ _id: "d1", title: "Andromedus Realtime", category: "docs" }]);
    expect(calls[0]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/db/search?shardKey=org_1");
    expect(calls[0]!.body).toEqual({
      table: "articles",
      indexName: "search_title",
      query: "realtime",
      filter: { category: "docs" },
      limit: 5,
      shardKey: "org_1",
    });

    const vecHits = await live.db.vectorSearch<{ _id: string; title: string }>(
      "articles",
      "by_embedding",
      {
        vector: [0.1, 0.9, 0.2],
        limit: 3,
        metric: "cosine",
        minScore: 0.5,
        filter: { category: "docs" },
      },
    );
    expect(vecHits).toHaveLength(1);
    expect(vecHits[0]!._score).toBe(0.98);
    expect(vecHits[0]!.doc.title).toBe("Andromedus Realtime");
    expect(calls[1]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/db/vector-search");
    expect(calls[1]!.body).toEqual({
      table: "articles",
      indexName: "by_embedding",
      vector: [0.1, 0.9, 0.2],
      limit: 3,
      metric: "cosine",
      minScore: 0.5,
      filter: { category: "docs" },
    });
  });

  test("covers live.storage full lifecycle including upload, download, metadata, signed urls, list, delete, and multipart", async () => {
    const uploadedBinaries: Uint8Array[] = [];
    const { fetchImpl, calls } = createMockFetch((req, init) => {
      const path = new URL(req.url).pathname;
      if (path.endsWith("/storage/upload-url") && req.method === "POST") {
        return jsonRes({
          uploadUrl: "https://api.andromedus.dev/v1/projects/acme/storage/upload?token=tok_up",
          token: "tok_up",
          expiresAt: 1700003600000,
          maxBytes: 10_000_000,
        });
      }
      if (path.endsWith("/storage/upload") && req.method === "POST") {
        uploadedBinaries.push(init?.body as Uint8Array);
        return jsonRes({
          storageId: "st_1",
          contentType: req.headers["content-type"],
          sizeBytes: (init?.body as Uint8Array).byteLength,
          sha256: "abc123",
          access: "public",
          metadata: { tag: "avatar" },
          createdAt: 1700000000000,
        });
      }
      if (path.endsWith("/storage/files/st_1") && req.method === "GET") {
        return new Response(new Uint8Array([1, 2, 3, 4]), {
          status: 200,
          headers: { "content-type": "application/octet-stream" },
        });
      }
      if (path.endsWith("/storage/files/st_1/metadata") && req.method === "GET") {
        return jsonRes({
          storageId: "st_1",
          contentType: "text/plain",
          sizeBytes: 5,
          sha256: "abc123",
          access: "public",
          createdAt: 1700000000000,
        });
      }
      if (path.endsWith("/storage/files/st_missing/metadata") && req.method === "GET") {
        return jsonRes({ error: "not_found", message: "Not found" }, 404);
      }
      if (path.endsWith("/storage/files/st_1/url") && req.method === "POST") {
        return jsonRes({
          url: "https://api.andromedus.dev/v1/projects/acme/storage/files/st_1?token=sig_1",
          expiresAt: 1700003600000,
        });
      }
      if (path.endsWith("/storage/files") && req.method === "GET") {
        return jsonRes({
          files: [
            {
              storageId: "st_1",
              contentType: "text/plain",
              sizeBytes: 5,
              sha256: "abc123",
              access: "public",
              createdAt: 1700000000000,
            },
          ],
          usedBytes: 5,
          maxStorageBytes: 1000000,
        });
      }
      if (path.endsWith("/storage/files/st_1") && req.method === "DELETE") {
        return jsonRes({ deleted: true, storageId: "st_1" });
      }
      if (path.endsWith("/storage/multipart/create") && req.method === "POST") {
        return jsonRes({
          uploadId: "mp_1",
          contentType: "video/mp4",
          maxPartBytes: 5_000_000,
          expiresAt: 1700003600000,
        });
      }
      if (path.endsWith("/storage/multipart/mp_1/part/1") && req.method === "PUT") {
        uploadedBinaries.push(init?.body as Uint8Array);
        return jsonRes({ partNumber: 1, etag: "etag_1", sizeBytes: 3 });
      }
      if (path.endsWith("/storage/multipart/mp_1/complete") && req.method === "POST") {
        return jsonRes({
          storageId: "st_mp_1",
          contentType: "video/mp4",
          sizeBytes: 3,
          sha256: "def456",
          access: "private",
          createdAt: 1700000001000,
        });
      }
      if (path.endsWith("/storage/multipart/mp_2") && req.method === "DELETE") {
        return jsonRes({ aborted: true, uploadId: "mp_2" });
      }
      return jsonRes({ error: "not_found" }, 404);
    });

    const live = createAndromedusServer({
      url: "https://api.andromedus.dev",
      project: "acme",
      secretKey: "and_sec_storage",
      fetch: fetchImpl,
    });

    const upUrl = await live.storage.generateUploadUrl({ contentType: "image/png", maxBytes: 1024 });
    expect(upUrl.token).toBe("tok_up");

    const uploaded = await live.storage.upload("hello", {
      contentType: "text/plain",
      access: "public",
      metadata: { tag: "avatar" },
    });
    expect(uploaded.storageId).toBe("st_1");
    expect(new TextDecoder().decode(uploadedBinaries[0])).toBe("hello");
    expect(calls[1]!.headers["content-type"]).toBe("text/plain");
    expect(calls[1]!.headers["x-andromedus-access"]).toBe("public");
    expect(calls[1]!.headers["x-andromedus-metadata"]).toBe('{"tag":"avatar"}');

    const downloaded = await live.storage.get("st_1");
    expect([...downloaded]).toEqual([1, 2, 3, 4]);

    const meta = await live.storage.getMetadata("st_1");
    expect(meta?.storageId).toBe("st_1");
    expect(await live.storage.getMetadata("st_missing")).toBeNull();

    const signedUrl = await live.storage.getUrl("st_1", { expiresInSeconds: 600 });
    expect(signedUrl.url).toContain("token=sig_1");

    const listed = await live.storage.list({ limit: 10, prefix: "st_" });
    expect(listed).toHaveLength(1);
    expect(calls[6]!.url).toContain("limit=10&prefix=st_");

    const del = await live.storage.delete("st_1");
    expect(del.deleted).toBe(true);
    expect(calls[7]!.method).toBe("DELETE");

    const mp = await live.storage.createMultipart({ contentType: "video/mp4", access: "private" });
    expect(mp.uploadId).toBe("mp_1");
    const part = await live.storage.uploadPart("mp_1", 1, new Uint8Array([9, 8, 7]));
    expect(part.etag).toBe("etag_1");
    expect([...uploadedBinaries[1]!]).toEqual([9, 8, 7]);
    const done = await live.storage.completeMultipart("mp_1", [{ partNumber: 1, etag: "etag_1" }]);
    expect(done.storageId).toBe("st_mp_1");
    const aborted = await live.storage.abortMultipart("mp_2");
    expect(aborted.aborted).toBe(true);
  });

  test("covers live.snapshots and live.workflows external dispatch & callback", async () => {
    const { fetchImpl, calls } = createMockFetch((req) => {
      const path = new URL(req.url).pathname;
      if (path.endsWith("/snapshots/create") && req.method === "POST") {
        return jsonRes({
          id: "snap_1",
          label: "pre-migrate",
          schemaVersion: 3,
          tableCount: 2,
          rowCount: 42,
          sizeBytes: 8192,
          createdAt: 1700000010000,
        });
      }
      if (path.endsWith("/snapshots") && req.method === "GET") {
        return jsonRes({
          snapshots: [
            {
              id: "snap_1",
              label: "pre-migrate",
              schemaVersion: 3,
              tableCount: 2,
              rowCount: 42,
              sizeBytes: 8192,
              createdAt: 1700000010000,
            },
          ],
        });
      }
      if (path.endsWith("/snapshots/snap_1/restore") && req.method === "POST") {
        return jsonRes({
          ok: true,
          snapshotId: "snap_1",
          restoredTables: ["tasks", "users"],
          restoredRows: 42,
          schemaVersion: 3,
        });
      }
      if (path.endsWith("/workflows/wf_9/dispatch-external") && req.method === "POST") {
        return jsonRes({
          workflowId: "wf_9",
          stepName: "transcode",
          callbackUrl: "https://api.andromedus.dev/v1/projects/acme/workflows/wf_9/callback/transcode",
          callbackToken: "cb_tok_1",
          status: "waiting_callback",
          timeoutAt: 1700000600000,
        });
      }
      if (path.endsWith("/workflows/wf_9/callback/transcode") && req.method === "POST") {
        return jsonRes({
          id: "wf_9",
          name: "video-pipeline",
          status: "running",
          params: {},
          steps: [],
          error: null,
          wakeAt: null,
          waitingEventType: null,
          waitingStepName: null,
          waitingTimeoutAt: null,
          createdAt: 1,
          updatedAt: 2,
          completedAt: null,
        });
      }
      return jsonRes({ error: "not_found" }, 404);
    });

    const live = createAndromedusServer({
      url: "https://api.andromedus.dev",
      project: "acme",
      secretKey: "and_sec_wf",
      fetch: fetchImpl,
    });

    const createdSnap = await live.snapshots.create("pre-migrate");
    expect(createdSnap.id).toBe("snap_1");
    expect(calls[0]!.body).toEqual({ label: "pre-migrate" });

    const snaps = await live.snapshots.list(5);
    expect(snaps).toHaveLength(1);
    expect(calls[1]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/snapshots?limit=5");

    const restored = await live.snapshots.restore("snap_1");
    expect(restored.ok).toBe(true);
    expect(restored.restoredRows).toBe(42);
    expect(calls[2]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/snapshots/snap_1/restore");

    const dispatched = await live.workflows.dispatchExternal("wf_9", "transcode", {
      url: "https://gpu.example.com/run",
      payload: { videoId: "v1" },
      timeoutMs: 60_000,
      maxRetries: 2,
    });
    expect(dispatched.status).toBe("waiting_callback");
    expect(dispatched.callbackToken).toBe("cb_tok_1");
    expect(calls[3]!.body).toEqual({
      stepName: "transcode",
      url: "https://gpu.example.com/run",
      payload: { videoId: "v1" },
      timeoutMs: 60_000,
      maxRetries: 2,
    });

    const completed = await live.workflows.completeCallback(
      "wf_9",
      "transcode",
      { ok: true, output: { mp4Url: "https://cdn.example.com/out.mp4" } },
      { callbackToken: "cb_tok_1" },
    );
    expect(completed.status).toBe("running");
    expect(calls[4]!.headers["x-andromedus-callback-token"]).toBe("cb_tok_1");
    expect(calls[4]!.body).toEqual({
      ok: true,
      output: { mp4Url: "https://cdn.example.com/out.mp4" },
    });

    // Verify Phase 4 helper re-exports are wired from server.ts
    expect(typeof validateSchemaCompatibility).toBe("function");
    expect(typeof compilePostgresExtensionsSql).toBe("function");
    expect(computeVectorSimilarity([1, 0], [1, 0], "cosine")).toBeCloseTo(1, 5);
    expect(typeof applyRowDiffToPaginatedPages).toBe("function");
    expect(typeof flattenPaginatedPages).toBe("function");
    expect(createSearchQueryBuilder().search("title", "hello").searchQuery).toBe("hello");
  });

  test("supports ephemeral publish and publishBatch with per-item and top-level options", async () => {
    const { fetchImpl, calls } = createMockFetch((req) => {
      if (req.url.includes("/publish/batch")) {
        return jsonRes({
          results: [
            { seq: 0, delivered: 2 },
            { seq: 9, delivered: 1 },
          ],
          delivered: 3,
        });
      }
      return jsonRes({ seq: 0, delivered: 2 });
    });

    const server = createAndromedusServer({
      url: "https://api.andromedus.dev",
      project: "acme",
      secretKey: "and_sec_ephemeral",
      fetch: fetchImpl,
    });

    // ephemeral via opts
    const res1 = await server.publish(
      "stream:r1",
      { event: "token.delta", payload: { chunk: "hi" } },
      { ephemeral: true, shardKey: "r1" },
    );
    expect(res1).toEqual({ seq: 0, delivered: 2 });
    expect(calls[0]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/publish?shardKey=r1");
    expect(calls[0]!.body).toEqual({
      topic: "stream:r1",
      event: "token.delta",
      payload: { chunk: "hi" },
      ephemeral: true,
      shardKey: "r1",
    });

    // ephemeral via input
    await server.publish("stream:r1", { event: "token.done", payload: null, ephemeral: true });
    expect(calls[1]!.body).toEqual({
      topic: "stream:r1",
      event: "token.done",
      payload: null,
      ephemeral: true,
    });

    // empty publishBatch short-circuits without calling fetch
    const emptyBatch = await server.publishBatch([]);
    expect(emptyBatch).toEqual({ results: [], delivered: 0 });
    expect(calls).toHaveLength(2);

    // publishBatch sends normalized items + top-level defaults
    const batch = await server.publishBatch(
      [
        { topic: "stream:r1", event: "token.delta", payload: { i: 1 }, ephemeral: true, shardKey: "r1" },
        { topic: "thread:t1", event: "message.saved", payload: { id: "m1" }, ephemeral: false, hub: "shard-2" },
      ],
      { ephemeral: true },
    );
    expect(batch).toEqual({
      results: [
        { seq: 0, delivered: 2 },
        { seq: 9, delivered: 1 },
      ],
      delivered: 3,
    });
    expect(calls[2]!.url).toBe("https://api.andromedus.dev/v1/projects/acme/publish/batch");
    expect(calls[2]!.body).toEqual({
      items: [
        { topic: "stream:r1", event: "token.delta", payload: { i: 1 }, ephemeral: true, shardKey: "r1" },
        { topic: "thread:t1", event: "message.saved", payload: { id: "m1" }, ephemeral: false, hub: "shard-2" },
      ],
      ephemeral: true,
    });
  });
});
