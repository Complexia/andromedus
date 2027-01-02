import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  LEGACY_WEBHOOK_SIGNATURE_HEADER,
  LEGACY_WEBHOOK_TIMESTAMP_HEADER,
  signHs256Jwt,
  verifyWebhookSignature,
  WEBHOOK_SIGNATURE_HEADER,
  WEBHOOK_TIMESTAMP_HEADER,
} from "./auth";
import {
  decodeWsFrame,
  defaultTopicAllowed,
  estimateSqlRowBytes,
  isBackendRelease,
  isInternalBookkeepingSql,
  isWriteWsFrame,
  MAX_DB_QUERY_RESULT_BYTES,
  NonRetryableError,
  parseCron,
  StandaloneLiveHubCore,
  type LiveSocketHandle,
  type LiveSql,
  type LocalJobHandler,
  type LocalQueueDefinition,
  type StandaloneSocketAttachment,
} from "./hub-core";
import { resolveProjectLimits } from "./limits";
import { ReadCheckpoint } from "./read-checkpoint";
import { UsageBatch } from "./usage-batch";
import { INTERNAL_SECRET_AUTHED_HEADER, LiveError, type LiveHubRuntimeContext, type LiveUser, type ServerLiveMessage, type WorkflowHandler } from "./types";

function createSqliteBackend(opts?: { omitExecBounded?: boolean }): LiveSql {
  const db = new Database(":memory:");
  const backend: LiveSql = {
    exec<T extends Record<string, unknown>>(query: string, ...params: unknown[]): T[] {
      const stmt = db.query(query);
      if (stmt.columnNames.length > 0) {
        return stmt.all(...(params as never[])) as T[];
      }
      stmt.run(...(params as never[]));
      return [];
    },
    transactionSync<T>(fn: () => T): T {
      return db.transaction(fn)();
    },
  };
  if (!opts?.omitExecBounded) {
    backend.execBounded = <T extends Record<string, unknown>>(maxRows: number, query: string, ...params: unknown[]) => {
      const stmt = db.query(query);
      if (stmt.columnNames.length === 0) {
        stmt.run(...(params as never[]));
        return { rows: [], truncated: false };
      }
      const rows: T[] = [];
      let totalBytes = 0;
      let truncated = false;
      for (const row of stmt.iterate(...(params as never[]))) {
        if (rows.length >= maxRows) {
          truncated = true;
          break;
        }
        const record = row as unknown as T;
        totalBytes += estimateSqlRowBytes(record);
        if (totalBytes > MAX_DB_QUERY_RESULT_BYTES) {
          throw new LiveError(
            "payload_too_large",
            `SQL query result exceeded maximum allowed size (${MAX_DB_QUERY_RESULT_BYTES} bytes).`,
            413,
          );
        }
        rows.push(record);
      }
      return { rows, truncated };
    };
  }
  return backend;
}

class MockSocket implements LiveSocketHandle {
  sent: string[] = [];
  closed = false;
  closeCode?: number;
  closeReason?: string;
  private attachment: StandaloneSocketAttachment | null;

  constructor(attachment: StandaloneSocketAttachment | null) {
    this.attachment = attachment;
  }

  send(data: string): void {
    this.sent.push(data);
  }

  close(code?: number, reason?: string): void {
    this.closed = true;
    this.closeCode = code;
    this.closeReason = reason;
  }

  getAttachment(): StandaloneSocketAttachment | null {
    return this.attachment;
  }

  setAttachment(attachment: StandaloneSocketAttachment): void {
    this.attachment = attachment;
  }

  messages(): ServerLiveMessage[] {
    return this.sent.filter((s) => s.startsWith("{")).map((s) => JSON.parse(s) as ServerLiveMessage);
  }

  clear(): void {
    this.sent = [];
  }
}

function createHarness(opts?: {
  deferObservability?: boolean;
  functionLoader?: WorkerLoader;
  refreshContext?: (prior: LiveHubRuntimeContext) => Promise<LiveHubRuntimeContext | null>;
  limits?: Partial<LiveHubRuntimeContext["limits"]>;
  signingSecret?: string;
  webhookUrl?: string | null;
  authMode?: LiveHubRuntimeContext["authConfig"]["mode"];
  allowAnonymous?: boolean;
  scopedTopicPrefixes?: string[];
  unmetered?: boolean;
  hub?: string;
  status?: LiveHubRuntimeContext["status"];
  isAnonymous?: boolean;
  expiresAt?: string | null;
  getDatabaseSize?: () => number;
  deleteAll?: () => Promise<void>;
  storageBucket?: R2Bucket;
  sql?: LiveSql;
  nowStart?: number;
  fetchImpl?: typeof fetch;
  jobHandlers?: Map<string, LocalJobHandler>;
  queueHandlers?: Map<string, LocalQueueDefinition>;
  workflowHandlers?: Map<string, WorkflowHandler>;
}) {
  let currentNow = opts?.nowStart ?? 1_750_000_000_000;
  let alarmAt: number | null = null;
  const sockets: MockSocket[] = [];
  const context: LiveHubRuntimeContext = {
    projectId: "proj_1",
    projectSlug: "acme",
    hub: opts?.hub ?? "global",
    limits: resolveProjectLimits("free", opts?.limits),
    authConfig: {
      mode: opts?.authMode ?? "hs256",
      jwksUrl: null,
      issuer: null,
      audience: null,
      allowAnonymous: opts?.allowAnonymous ?? true,
      ...(opts?.scopedTopicPrefixes ? { scopedTopicPrefixes: opts.scopedTopicPrefixes } : {}),
    },
    signingSecret: opts?.signingSecret ?? "test-hs256-secret",
    webhookUrl: opts?.webhookUrl ?? null,
    status: opts?.status ?? "active",
    isAnonymous: opts?.isAnonymous ?? false,
    expiresAt: opts?.expiresAt ?? null,
    ...(opts?.unmetered ? { unmetered: true } : {}),
  };

  const core = new StandaloneLiveHubCore({
    deferObservability: opts?.deferObservability,
    sql: opts?.sql ?? createSqliteBackend(),
    functionLoader: opts?.functionLoader,
    refreshContext: opts?.refreshContext,
    sockets: { list: () => sockets },
    alarm: {
      set: async (ts) => {
        alarmAt = ts;
      },
      delete: async () => {
        alarmAt = null;
      },
    },
    getDatabaseSize: opts?.getDatabaseSize,
    deleteAll: opts?.deleteAll,
    storageBucket: opts?.storageBucket,
    context,
    now: () => currentNow,
    fetchImpl: opts?.fetchImpl,
    jobHandlers: opts?.jobHandlers,
    queueHandlers: opts?.queueHandlers,
    workflowHandlers: opts?.workflowHandlers,
  });
  core.initSchema();

  const connect = (user: LiveUser | null = null, expiresAt: number | null = null): MockSocket => {
    const att = core.createAttachment(user, expiresAt);
    const ws = new MockSocket(att);
    sockets.push(ws);
    core.onConnect(ws);
    return ws;
  };

  return {
    core,
    sockets,
    connect,
    getNow: () => currentNow,
    setNow: (ms: number) => {
      currentNow = ms;
    },
    advance: (ms: number) => {
      currentNow += ms;
    },
    getAlarmAt: () => alarmAt,
  };
}

describe("WebSocket hello & in-band auth token refresh", () => {
  test("presence saturation cannot starve refresh and auth floods have a separate budget", async () => {
    const secret = ["ws", "refresh", "budget", "fixture"].join("-");
    const h = createHarness({ signingSecret: secret });
    const ws = h.connect({ id: "a" });
    const send = (msg: unknown) => h.core.onMessage(ws, JSON.stringify(msg));
    const presence = { type: "presence", topic: "room:lobby", data: {} };
    const token = await signHs256Jwt({ sub: "a", exp: Math.floor(h.getNow() / 1000) + 90 }, secret);
    for (let i = 0; i < 60; i++) await send(presence);
    ws.clear();
    await send(presence);
    expect(ws.messages()[0]).toMatchObject({ type: "error", code: "limit_exceeded", message: expect.stringContaining("client.stream()") });
    ws.clear();
    await send({ type: "auth", token: "bad" });
    expect(ws.messages()[0]).toMatchObject({ type: "auth_error", code: "unauthorized" });
    for (let i = 0; i < 5; i++) await send({ type: "auth", token });
    expect(ws.messages().filter(m => m.type === "auth_ok")).toHaveLength(5);
    ws.clear();
    await send({ type: "auth", token });
    await send(presence);
    expect(ws.messages()[0]).toMatchObject({ type: "auth_error", code: "limit_exceeded" });
    expect(ws.messages()[1]).toMatchObject({ type: "error", code: "limit_exceeded" });
    expect(ws.getAttachment()?.user?.id).toBe("a");
    h.advance(10_000);
    ws.clear();
    await send({ type: "auth", token });
    expect(ws.messages()[0]).toMatchObject({ type: "auth_ok" });
    for (let i = 0; i < 18; i++) await send({ type: "auth", token: "bad" });
    expect(ws.closed).toBe(true);
  });

  test("sends hello on connect, upgrades anonymous -> authed, rotates token, and revokes unauthorized user:* topics on identity switch", async () => {
    const secret = ["ws", "auth", "refresh", "fixture"].join("-");
    const h = createHarness({ signingSecret: secret });
    const nowSec = Math.floor(h.getNow() / 1000);

    // 1. Connect anonymously -> receives hello
    const ws = h.connect(null, null);
    const hello = ws.messages()[0];
    expect(hello).toMatchObject({
      type: "hello",
      project: "acme",
      hub: "global",
      user: null,
      expiresAt: null,
    });

    // Anonymous cannot subscribe to user:alice
    ws.clear();
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "user:alice" }));
    expect(ws.messages()[0]).toMatchObject({ type: "error", code: "forbidden", topic: "user:alice" });

    // 2. Upgrade anonymous -> alice via in-band { type: "auth", token }
    const aliceToken1 = await signHs256Jwt(
      { sub: "alice", name: "Alice", email: "alice@acme.io", exp: nowSec + 60 },
      secret,
    );
    ws.clear();
    await h.core.onMessage(ws, JSON.stringify({ type: "auth", token: aliceToken1 }));
    expect(ws.closed).toBe(false);
    expect(ws.messages()[0]).toMatchObject({
      type: "auth_ok",
      user: { id: "alice", name: "Alice", email: "alice@acme.io" },
      expiresAt: (nowSec + 60) * 1000,
    });

    // Now alice can subscribe to public, private, and user:alice + set presence
    ws.clear();
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "room:lobby" }));
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "private:team" }));
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "user:alice" }));
    await h.core.onMessage(ws, JSON.stringify({ type: "presence", topic: "user:alice", data: { status: "online" } }));
    expect(ws.getAttachment()?.topics).toEqual(["room:lobby", "private:team", "user:alice"]);

    // 3. Invalid token sends auth_error without dropping socket or revoking alice
    ws.clear();
    await h.core.onMessage(ws, JSON.stringify({ type: "auth", token: "not.a.valid.jwt" }));
    expect(ws.closed).toBe(false);
    expect(ws.messages()[0]).toMatchObject({ type: "auth_error", code: "unauthorized" });
    expect(ws.getAttachment()?.user?.id).toBe("alice");

    // 4. Rotate alice's token with extended expiry (no topics revoked)
    const aliceToken2 = await signHs256Jwt({ sub: "alice", name: "Alice V2", exp: nowSec + 3600 }, secret);
    ws.clear();
    await h.core.onMessage(ws, JSON.stringify({ type: "auth", token: aliceToken2 }));
    expect(ws.messages()).toHaveLength(1);
    expect(ws.messages()[0]).toMatchObject({
      type: "auth_ok",
      user: { id: "alice", name: "Alice V2" },
      expiresAt: (nowSec + 3600) * 1000,
    });
    expect(ws.getAttachment()?.topics).toEqual(["room:lobby", "private:team", "user:alice"]);

    // 5. Switch identity to bob -> automatically unsubscribes user:alice with reason: "unauthorized"
    const bobToken = await signHs256Jwt({ sub: "bob", name: "Bob", exp: nowSec + 3600 }, secret);
    ws.clear();
    await h.core.onMessage(ws, JSON.stringify({ type: "auth", token: bobToken }));
    const msgs = ws.messages();
    expect(msgs).toContainEqual({ type: "unsubscribed", topic: "user:alice", reason: "unauthorized" });
    expect(msgs.find((m) => m.type === "auth_ok")).toMatchObject({
      type: "auth_ok",
      user: { id: "bob", name: "Bob" },
    });
    expect(ws.getAttachment()?.topics).toEqual(["room:lobby", "private:team"]);
    expect(h.core.peersForTopic("user:alice")).toEqual([]);
  });

  test("rejects new protected topic subscriptions after token expires until refreshed", async () => {
    const secret = "expiry-secret";
    const h = createHarness({ signingSecret: secret });
    const nowSec = Math.floor(h.getNow() / 1000);
    const ws = h.connect({ id: "alice" }, (nowSec + 10) * 1000);

    // Advance past expiration
    h.advance(15_000);
    ws.clear();
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "user:alice" }));
    expect(ws.messages()[0]).toMatchObject({ type: "error", code: "unauthorized", topic: "user:alice" });

    // Refresh in-band and retry subscribe
    const refreshed = await signHs256Jwt({ sub: "alice", exp: Math.floor(h.getNow() / 1000) + 600 }, secret);
    ws.clear();
    await h.core.onMessage(ws, JSON.stringify({ type: "auth", token: refreshed }));
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "user:alice" }));
    expect(ws.messages().some((m) => m.type === "subscribed" && m.topic === "user:alice")).toBe(true);
  });
});

describe("Tier limit enforcement", () => {
  test("enforces maxPayloadBytes, maxTopicsPerSocket, maxConnectionsPerProject, maxRingEventsPerTopic, and maxPendingJobs", async () => {
    const h = createHarness({
      limits: {
        maxConnectionsPerProject: 2,
        maxPayloadBytes: 256,
        maxTopicsPerSocket: 2,
        maxRingEventsPerTopic: 3,
        maxPendingJobs: 2,
      },
    });

    // maxConnectionsPerProject = 2
    expect(h.core.canAcceptConnection()).toBe(true);
    const ws1 = h.connect({ id: "u1" });
    expect(h.core.canAcceptConnection()).toBe(true);
    h.connect({ id: "u2" });
    expect(h.core.canAcceptConnection()).toBe(false);

    // maxTopicsPerSocket = 2
    ws1.clear();
    await h.core.onMessage(ws1, JSON.stringify({ type: "subscribe", topic: "t1" }));
    await h.core.onMessage(ws1, JSON.stringify({ type: "subscribe", topic: "t2" }));
    await h.core.onMessage(ws1, JSON.stringify({ type: "subscribe", topic: "t3" }));
    expect(ws1.messages().at(-1)).toMatchObject({ type: "error", code: "limit_exceeded", topic: "t3" });

    // maxPayloadBytes = 256 -> publish, stateSet, and WS frame reject oversized payloads
    const bigPayload = { data: "x".repeat(400) };
    expect(() => h.core.publish("t1", "big", bigPayload)).toThrow(/exceeds the 256 byte limit/);
    try {
      h.core.stateSet("bigkey", bigPayload);
      expect.unreachable("should throw");
    } catch (err) {
      expect((err as { status?: number; code?: string }).status).toBe(413);
      expect((err as { code?: string }).code).toBe("payload_too_large");
    }
    ws1.clear();
    await h.core.onMessage(ws1, JSON.stringify({ type: "presence", topic: "t1", data: bigPayload }));
    expect(ws1.messages()[0]).toMatchObject({ type: "error", code: "payload_too_large" });

    // maxRingEventsPerTopic = 3 -> publish 5 events, only last 3 retained; since=1 triggers resync, since=3 replays 4 & 5
    for (let i = 1; i <= 5; i++) {
      h.core.publish("ring", "tick", { n: i });
    }
    const wsReconnect = new MockSocket(h.core.createAttachment(null, null));
    await h.core.onMessage(wsReconnect, JSON.stringify({ type: "subscribe", topic: "ring", since: 1 }));
    expect(wsReconnect.messages().some((m) => m.type === "resync" && m.topic === "ring" && m.seq === 5)).toBe(true);

    const wsCatchup = new MockSocket(h.core.createAttachment(null, null));
    await h.core.onMessage(wsCatchup, JSON.stringify({ type: "subscribe", topic: "ring", since: 3 }));
    const replayed = wsCatchup.messages().filter((m) => m.type === "event");
    expect(replayed.map((m) => (m.type === "event" ? m.seq : -1))).toEqual([4, 5]);

    expect(wsCatchup.messages().map((msg) => msg.type)).toEqual(["event", "event", "subscribed"]);

    // A fresh HTTP snapshot has sequence zero before the first write.
    const fresh = createHarness();
    fresh.core.invalidate(["__fn:dirty:tasks"]);
    const first = new MockSocket(fresh.core.createAttachment({ id: "u1" }, null));
    await fresh.core.onMessage(first, JSON.stringify({ type: "subscribe", topic: "__fn:dirty:tasks", since: 0 }));
    expect(first.messages().map((msg) => msg.type)).toEqual(["event", "subscribed"]);

    // maxPendingJobs = 2
    await h.core.scheduleJob({ name: "j1", payload: {}, runAt: h.getNow() + 10_000 });
    await h.core.scheduleJob({ name: "j2", payload: {}, runAt: h.getNow() + 20_000 });
    try {
      await h.core.scheduleJob({ name: "j3", payload: {}, runAt: h.getNow() + 30_000 });
      expect.unreachable("should throw");
    } catch (err) {
      expect((err as { status?: number; code?: string }).status).toBe(429);
      expect((err as { code?: string }).code).toBe("limit_exceeded");
    }

    // Stats reflect live counts + active limits
    const stats = h.core.getStats();
    expect(stats.connections).toBe(2);
    expect(stats.subscribedTopics).toBe(2);
    expect(stats.pendingJobs).toBe(2);
    expect(stats.limits.maxPendingJobs).toBe(2);
  });
});

describe("Jobs, Queues + DLQ, HMAC webhook delivery, and Workflows", () => {
  test("dispatches scheduled jobs via HMAC-SHA256 signed webhooks with retry backoff", async () => {
    const signingSecret = crypto.randomUUID();
    const calls: Array<{
      url: string;
      sig: string | null;
      ts: string | null;
      legacySig: string | null;
      legacyTs: string | null;
      body: string;
    }> = [];
    let attemptNum = 0;

    const mockFetch = (async (input: string | URL | Request, init?: RequestInit) => {
      attemptNum += 1;
      const headers = new Headers(init?.headers);
      calls.push({
        url: String(input),
        sig: headers.get(WEBHOOK_SIGNATURE_HEADER),
        ts: headers.get(WEBHOOK_TIMESTAMP_HEADER),
        legacySig: headers.get(LEGACY_WEBHOOK_SIGNATURE_HEADER),
        legacyTs: headers.get(LEGACY_WEBHOOK_TIMESTAMP_HEADER),
        body: String(init?.body ?? ""),
      });
      if (attemptNum === 1) {
        return new Response("temporary error", { status: 500 });
      }
      return Response.json({ ok: true });
    }) as unknown as typeof fetch;

    const h = createHarness({
      signingSecret,
      webhookUrl: "https://hooks.acme.io/default",
      fetchImpl: mockFetch,
    });

    const job = await h.core.scheduleJob({
      name: "send.digest",
      payload: { userId: "u42" },
      delayMs: 1_000,
      backoffMs: 2_000,
      maxAttempts: 3,
      webhookUrl: "https://hooks.acme.io/jobs",
    });
    expect(job.status).toBe("scheduled");

    // Advance 1s -> attempt 1 fails with 500 and schedules retry
    h.advance(1_000);
    const run1 = await h.core.runAlarm();
    expect(run1).toEqual({ ran: 1, succeeded: 0, failed: 1 });
    const afterFail = h.core.getJob(job.id)!;
    expect(afterFail.status).toBe("scheduled");
    expect(afterFail.attempts).toBe(1);
    expect(afterFail.lastError).toContain("500");

    // Verify HMAC signature on webhook request (both Andromedus and legacy headers)
    expect(calls[0]!.url).toBe("https://hooks.acme.io/jobs");
    expect(calls[0]!.sig).toBe(calls[0]!.legacySig);
    expect(calls[0]!.ts).toBe(calls[0]!.legacyTs);
    expect(
      await verifyWebhookSignature(signingSecret, calls[0]!.ts!, calls[0]!.body, calls[0]!.sig!),
    ).toBe(true);
    expect(
      await verifyWebhookSignature(signingSecret, calls[0]!.legacyTs!, calls[0]!.body, calls[0]!.legacySig!),
    ).toBe(true);

    // Advance 2s -> attempt 2 succeeds
    h.advance(2_000);
    const run2 = await h.core.runAlarm();
    expect(run2).toEqual({ ran: 1, succeeded: 1, failed: 0 });
    expect(h.core.getJob(job.id)!.status).toBe("completed");
  });

  test("dispatches queue batches via signed webhook, handles partial retry -> DLQ -> replay -> purge", async () => {
    const signingSecret = ["whsec", "queues", "456"].join("_");
    const deliveredBatches: Array<{ sigValid: boolean; messageCount: number }> = [];
    let shouldFailId: string | null = null;

    const mockFetch = (async (_input: string | URL | Request, init?: RequestInit) => {
      const headers = new Headers(init?.headers);
      const rawBody = String(init?.body ?? "");
      const sigValid =
        (await verifyWebhookSignature(
          signingSecret,
          headers.get(WEBHOOK_TIMESTAMP_HEADER)!,
          rawBody,
          headers.get(WEBHOOK_SIGNATURE_HEADER)!,
        )) &&
        (await verifyWebhookSignature(
          signingSecret,
          headers.get(LEGACY_WEBHOOK_TIMESTAMP_HEADER)!,
          rawBody,
          headers.get(LEGACY_WEBHOOK_SIGNATURE_HEADER)!,
        ));
      const parsed = JSON.parse(rawBody) as { messages: Array<{ id: string }> };
      deliveredBatches.push({ sigValid, messageCount: parsed.messages.length });
      if (shouldFailId && parsed.messages.some((m) => m.id === shouldFailId)) {
        return Response.json({
          ackIds: parsed.messages.filter((m) => m.id !== shouldFailId).map((m) => m.id),
          retryIds: [{ id: shouldFailId, delaySeconds: 1 }],
        });
      }
      return Response.json({ ackAll: true });
    }) as unknown as typeof fetch;

    const h = createHarness({
      signingSecret,
      webhookUrl: "https://hooks.acme.io/queues",
      fetchImpl: mockFetch,
    });

    // Idempotency deduplication
    const m1 = await h.core.queueSend({ queue: "emails", body: { to: "a@b.com" }, idempotencyKey: "k1", maxRetries: 2 });
    const m1Dup = await h.core.queueSend({ queue: "emails", body: { to: "a@b.com" }, idempotencyKey: "k1", maxRetries: 2 });
    expect(m1Dup.deduplicated).toBe(true);
    expect(m1Dup.id).toBe(m1.id);

    const m2 = await h.core.queueSend({ queue: "emails", body: { to: "fail@b.com" }, maxRetries: 2 });
    shouldFailId = m2.id;

    // First alarm: m1 acked, m2 retried (attempt 1 of 2)
    await h.core.runAlarm();
    expect(deliveredBatches[0]).toEqual({ sigValid: true, messageCount: 2 });
    expect(h.core.queueStats("emails")).toEqual({
      queue: "emails",
      pending: 0,
      delayed: 1,
      processing: 0,
      deadLettered: 0,
    });

    // Second alarm after 1s: m2 hits maxRetries=2 -> moved to DLQ
    h.advance(1_000);
    await h.core.runAlarm();
    expect(h.core.queueStats("emails").deadLettered).toBe(1);
    const dlq = h.core.queueListDeadLetters("emails");
    expect(dlq).toHaveLength(1);
    expect(dlq[0]!.id).toBe(m2.id);

    // Replay DLQ message and let it succeed
    shouldFailId = null;
    expect(await h.core.queueReplayDeadLetter("emails", m2.id)).toBe(true);
    await h.core.runAlarm();
    expect(h.core.queueStats("emails")).toEqual({
      queue: "emails",
      pending: 0,
      delayed: 0,
      processing: 0,
      deadLettered: 0,
    });
  });

  test("executes durable multi-step workflows with sleep, waitForEvent, pause/resume, and NonRetryableError", async () => {
    const wfHandlers = new Map<string, WorkflowHandler>();
    let stepCalls = 0;

    wfHandlers.set("order.fulfill", async (event, step) => {
      const order = event.payload as { orderId: string };
      const charged = await step.do("charge", async () => {
        stepCalls += 1;
        return { charged: true, orderId: order.orderId };
      });
      await step.sleep("cooldown", "5 seconds");
      const approval = await step.waitForEvent<{ approvedBy: string }>("wait-approval", {
        type: "order.approved",
        timeout: "1 minute",
      });
      return { ...charged, approvedBy: approval.payload.approvedBy };
    });

    wfHandlers.set("fail.fast", async (_event, step) => {
      await step.do("boom", { retries: { limit: 3 } }, () => {
        throw new NonRetryableError("fatal business error");
      });
      return null;
    });

    const h = createHarness({ workflowHandlers: wfHandlers });
    const created = await h.core.workflowCreate({ id: "wf-order-1", name: "order.fulfill", params: { orderId: "ord_9" } });
    expect(created.status).toBe("queued");

    // Run 1: executes charge, suspends on sleep
    await h.core.runAlarm();
    expect(h.core.workflowGet("wf-order-1")!.status).toBe("sleeping");
    expect(stepCalls).toBe(1);

    // Pause & resume while sleeping
    expect((await h.core.workflowPause("wf-order-1")).status).toBe("paused");
    expect((await h.core.workflowResume("wf-order-1")).status).toBe("sleeping");

    // Advance 5s -> completes sleep, suspends on waitForEvent (charge NOT re-run!)
    h.advance(5_000);
    await h.core.runAlarm();
    expect(h.core.workflowGet("wf-order-1")!.status).toBe("waiting");
    expect(stepCalls).toBe(1);

    // Send event -> completes workflow
    expect(await h.core.workflowSendEvent({ id: "wf-order-1", type: "order.approved", payload: { approvedBy: "mgr_1" } })).toEqual({
      accepted: true,
    });
    await h.core.runAlarm();
    const done = h.core.workflowGet("wf-order-1")!;
    expect(done.status).toBe("complete");
    expect(done.output).toEqual({ charged: true, orderId: "ord_9", approvedBy: "mgr_1" });
    expect(stepCalls).toBe(1);

    // NonRetryableError fails immediately without retry
    await h.core.workflowCreate({ id: "wf-fail-1", name: "fail.fast" });
    await h.core.runAlarm();
    const failed = h.core.workflowGet("wf-fail-1")!;
    expect(failed.status).toBe("errored");
    expect(failed.error).toContain("fatal business error");
  });
});

describe("Hot SQLite state optimistic concurrency (expectedVersion CAS)", () => {
  test("creates with expectedVersion: 0, updates matching version, rejects stale version without mutating or broadcasting", async () => {
    const h = createHarness();
    const ws = h.connect({ id: "alice" });
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "room:1" }));
    ws.clear();

    // expectedVersion: 0 creates a new key at version 1
    const v1 = h.core.stateSet("doc:1", { title: "Draft" }, { expectedVersion: 0, topic: "room:1" });
    expect(v1.version).toBe(1);
    expect(v1.value).toEqual({ title: "Draft" });
    expect(ws.messages().filter((m) => m.type === "event")).toHaveLength(1);

    // expectedVersion: 0 rejects when key already exists
    ws.clear();
    try {
      h.core.stateSet("doc:1", { title: "Overwrite" }, { expectedVersion: 0, topic: "room:1" });
      expect.unreachable("should throw 409 conflict");
    } catch (err) {
      expect((err as { code?: string; status?: number }).code).toBe("conflict");
      expect((err as { code?: string; status?: number }).status).toBe(409);
    }
    expect(h.core.stateGet("doc:1")?.value).toEqual({ title: "Draft" });
    expect(ws.messages()).toHaveLength(0);

    // expectedVersion: 1 updates version 1 -> 2
    const v2 = h.core.stateSet("doc:1", { title: "Final" }, { expectedVersion: 1, topic: "room:1", event: "doc.saved" });
    expect(v2.version).toBe(2);
    expect(v2.value).toEqual({ title: "Final" });
    expect(ws.messages().filter((m) => m.type === "event" && m.event === "doc.saved")).toHaveLength(1);

    // Stale expectedVersion: 1 fails with 409 conflict without modifying value or broadcasting
    ws.clear();
    try {
      h.core.stateSet("doc:1", { title: "Stale" }, { expectedVersion: 1, topic: "room:1", event: "doc.saved" });
      expect.unreachable("should throw 409 conflict");
    } catch (err) {
      expect((err as { code?: string; status?: number }).code).toBe("conflict");
      expect((err as { code?: string; status?: number }).status).toBe(409);
    }
    expect(h.core.stateGet("doc:1")?.version).toBe(2);
    expect(h.core.stateGet("doc:1")?.value).toEqual({ title: "Final" });
    expect(ws.messages()).toHaveLength(0);

    // Non-existent key with expectedVersion > 0 fails with 409 conflict
    try {
      h.core.stateSet("doc:missing", { a: 1 }, { expectedVersion: 1 });
      expect.unreachable("should throw 409 conflict");
    } catch (err) {
      expect((err as { code?: string; status?: number }).code).toBe("conflict");
      expect((err as { code?: string; status?: number }).status).toBe(409);
    }
  });

  test("allows recreating expired TTL key with expectedVersion: 0 at version 1 and resets version without CAS", () => {
    const h = createHarness();

    const first = h.core.stateSet("lock:job", { owner: "w1" }, { ttlMs: 5_000, expectedVersion: 0 });
    expect(first.version).toBe(1);
    const bumped = h.core.stateSet("lock:job", { owner: "w1-renew" }, { ttlMs: 5_000, expectedVersion: 1 });
    expect(bumped.version).toBe(2);

    // Still live -> expectedVersion: 0 fails
    expect(() => h.core.stateSet("lock:job", { owner: "w2" }, { expectedVersion: 0 })).toThrow(/already exists/);

    // Advance past TTL -> expectedVersion: 0 succeeds and version resets cleanly to 1
    h.advance(5_000);
    const recreated = h.core.stateSet("lock:job", { owner: "w2" }, { ttlMs: 5_000, expectedVersion: 0 });
    expect(recreated.version).toBe(1);
    expect(recreated.value).toEqual({ owner: "w2" });

    // Also resets version cleanly to 1 on expired key even without expectedVersion
    h.core.stateSet("lock:job", { owner: "w2-v2" }, { ttlMs: 1_000 });
    expect(h.core.stateGet("lock:job")?.version).toBe(2);
    h.advance(1_000);
    const fresh = h.core.stateSet("lock:job", { owner: "w3" });
    expect(fresh.version).toBe(1);
  });

  test("rejects invalid expectedVersion values with 400 invalid", () => {
    const h = createHarness();
    for (const bad of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, "1" as unknown as number]) {
      try {
        h.core.stateSet("k", { v: 1 }, { expectedVersion: bad });
        expect.unreachable(`should reject ${String(bad)}`);
      } catch (err) {
        expect((err as { code?: string; status?: number }).code).toBe("invalid");
        expect((err as { code?: string; status?: number }).status).toBe(400);
      }
    }
  });
});

describe("Abuse protection, quotas, SSRF blocking, and expiry self-destruct", () => {
  test("enforces monthlyEvents quota across publish, state, and WS presence", async () => {
    const h = createHarness({ limits: { monthlyEvents: 3 } });
    const ws = h.connect({ id: "u1" });
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "room:1" }));
    ws.clear();

    h.core.publish("room:1", "ping", { n: 1 });
    h.core.stateSet("k1", { ok: true });
    h.core.publish("room:1", "ping", { n: 2 });
    expect(h.core.getMonthlyEventsUsed()).toBe(3);

    // 4th event rejected with 429 limit_exceeded
    try {
      h.core.publish("room:1", "ping", { n: 3 });
      expect.unreachable("should enforce monthlyEvents");
    } catch (err) {
      expect((err as { code?: string; status?: number }).code).toBe("limit_exceeded");
      expect((err as { code?: string; status?: number }).status).toBe(429);
    }

    // WS presence also respects monthlyEvents and replies with limit_exceeded error frame
    ws.clear();
    await h.core.onMessage(ws, JSON.stringify({ type: "presence", topic: "room:1", data: { typing: true } }));
    expect(ws.messages().at(-1)).toMatchObject({ type: "error", code: "limit_exceeded", topic: "room:1" });

    // Next UTC month resets counter cleanly
    h.advance(32 * 24 * 60 * 60 * 1000);
    expect(h.core.getMonthlyEventsUsed()).toBe(0);
    expect(h.core.publish("room:1", "ping", { n: 4 }).seq).toBeGreaterThan(0);
  });

  test("enforces SQLite database size cap across all write paths", async () => {
    let fakeDbSize = 1000;
    const h = createHarness({
      limits: { maxStorageBytes: 2000 },
      getDatabaseSize: () => fakeDbSize,
    });

    // Under budget -> writes succeed
    h.core.stateSet("small", { ok: true });

    // Exceed budget -> all write paths reject with 429 limit_exceeded
    fakeDbSize = 2500;
    expect(() => h.core.stateSet("blocked", { ok: false })).toThrow(/database storage quota exceeded/i);
    expect(() => h.core.publish("room:1", "evt", { a: 1 })).toThrow(/database storage quota exceeded/i);
    await expect(h.core.scheduleJob({ name: "j1", payload: {} })).rejects.toThrow(/database storage quota exceeded/i);
    await expect(h.core.queueSend({ queue: "q1", body: {} })).rejects.toThrow(/database storage quota exceeded/i);
    await expect(h.core.workflowCreate({ name: "wf1" })).rejects.toThrow(/database storage quota exceeded/i);
  });

  test("blocks SSRF webhook targets and disables outbound webhooks & recurring jobs on anonymous sandboxes", async () => {
    const h = createHarness();
    const blockedUrls = [
      "http://localhost:3000/hook",
      "http://127.0.0.1/hook",
      "http://169.254.169.254/latest/meta-data/",
      "http://10.0.0.5/internal",
      "http://192.168.1.1/admin",
      "http://172.16.0.1/internal",
      "http://[::1]/hook",
      "http://[::ffff:127.0.0.1]/hook",
      "http://0x7f000001/hook",
      "https://user:pass@hooks.example.com/hook",
    ];
    for (const bad of blockedUrls) {
      await expect(h.core.scheduleJob({ name: "ssrf", webhookUrl: bad })).rejects.toThrow();
    }

    // Anonymous sandbox: blocks outbound webhooks and recurring schedules
    const anon = createHarness({ isAnonymous: true });
    await expect(
      anon.core.scheduleJob({ name: "j1", webhookUrl: "https://hooks.example.com/ok" }),
    ).rejects.toThrow(/disabled on unclaimed anonymous sandboxes/i);
    await expect(
      anon.core.scheduleJob({ name: "j-cron", cron: "* * * * *" }),
    ).rejects.toThrow(/Recurring jobs and crons are disabled/i);
    await expect(
      anon.core.scheduleJob({ name: "j-every", intervalMs: 60_000 }),
    ).rejects.toThrow(/Recurring jobs and crons are disabled/i);
    await expect(
      anon.core.queueSend({ queue: "q", body: {}, webhookUrl: "https://hooks.example.com/q" }),
    ).rejects.toThrow(/disabled on unclaimed anonymous sandboxes/i);
    const wf = await anon.core.workflowCreate({ id: "wf-anon-1", name: "test" });
    await expect(
      anon.core.workflowDispatchExternal({ id: wf.id, stepName: "ext", url: "https://compute.example.com/run" }),
    ).rejects.toThrow(/disabled on unclaimed anonymous sandboxes/i);
  });

  test("expired anonymous sandbox alarm self-destructs instead of running zombie jobs", async () => {
    const nowStart = 1_750_000_000_000;
    const expiresAt = new Date(nowStart + 60_000).toISOString();
    let deleteAllCalled = 0;
    let webhookCalls = 0;

    const h = createHarness({
      nowStart,
      isAnonymous: true,
      expiresAt,
      refreshContext: async (prior) => prior,
      deleteAll: async () => {
        deleteAllCalled += 1;
      },
      fetchImpl: (async () => {
        webhookCalls += 1;
        return new Response("ok", { status: 200 });
      }) as unknown as typeof fetch,
    });

    const ws = h.connect({ id: "anon-u1" });
    h.core.stateSet("temp", { v: 1 });
    await h.core.scheduleJob({ name: "delayed", delayMs: 120_000 });
    // Alarm is scheduled at expiresAt (60s), earlier than the 120s job
    expect(h.getAlarmAt()).toBe(nowStart + 60_000);

    // Block work at expiry, then recheck after a short claim grace period.
    h.advance(61_000);
    await h.core.runAlarm();
    expect(deleteAllCalled).toBe(0);
    expect(h.getAlarmAt()).toBe(nowStart + 120_000);
    h.advance(60_000);
    const res = await h.core.runAlarm();
    expect(res).toEqual({ ran: 0, succeeded: 0, failed: 0 });
    expect(deleteAllCalled).toBe(1);
    expect(webhookCalls).toBe(0);
    expect(ws.closed).toBe(true);
    expect(h.getAlarmAt()).toBeNull();
  });

  test("owned preview cleanup requires protected status and a confirmed expiry", async () => {
    for (const confirmed of [true, false]) {
      let purged = false;
      const h = createHarness({
        nowStart: 100_000, expiresAt: new Date(120_000).toISOString(),
        refreshContext: async prior => ({ ...prior, protectedApp: confirmed }),
        deleteAll: async () => { purged = true; },
      });
      h.core.setRuntimeContext({ ...h.core.getRuntimeContext(), protectedApp: true });
      await h.core.ensureAnonymousExpiryAlarm();
      expect(h.getAlarmAt()).toBe(120_000);
      h.advance(90_000);
      await h.core.runAlarm();
      expect(purged).toBe(confirmed);
    }
  });

  test("claiming an idle sandbox preserves the database, function environment and claimed identity at expiry", async () => {
    const sql = createSqliteBackend();
    const nowStart = 1_750_000_000_000;
    const ttl = 72 * 60 * 60 * 1000;
    const expiresAt = new Date(nowStart + ttl).toISOString();
    const first = createHarness({ sql, nowStart, isAnonymous: true, expiresAt });
    first.core.setRuntimeContext(first.core.getRuntimeContext());
    first.core.stateSet("data", "saved");
    sql.exec("INSERT INTO _live_fn_code VALUES (1, 'v1', 'handler', '{}')");
    await first.core.ensureAnonymousExpiryAlarm();
    expect(first.getAlarmAt()).toBe(nowStart + ttl);
    // No RPC after the claim. A cold instance loads only the original metadata.
    const cold = createHarness({
      sql, nowStart: nowStart + ttl + 90_000,
      refreshContext: async (prior) => ({
        ...prior, isAnonymous: false, expiresAt: null, signingSecret: "rotated",
      }),
    });
    expect(cold.core.getRuntimeContext().isAnonymous).toBe(true);
    await cold.core.runAlarm();
    expect(cold.getAlarmAt()).toBeNull();
    const restarted = createHarness({ sql });
    expect(restarted.core.getRuntimeContext()).toMatchObject({
      isAnonymous: false, expiresAt: null, signingSecret: "rotated",
    });
    expect(restarted.core.stateGet("data")?.value).toBe("saved");
    expect(sql.exec("SELECT release, source, vars FROM _live_fn_code")).toEqual([
      { release: "v1", source: "handler", vars: "{}" },
    ]);
  });

  test("expiry cannot purge on control failure, missing project, identity mismatch or a concurrent claim", async () => {
    const nowStart = 1_750_000_000_000;
    let attempt = 0;
    let claim!: () => void;
    const h = createHarness({
      nowStart, isAnonymous: true, expiresAt: new Date(nowStart - 90_000).toISOString(),
      refreshContext: async (prior) => {
        switch (++attempt) {
          case 1: throw new Error("unavailable");
          case 2: return null;
          case 3: return { ...prior, projectId: "different" };
          default: claim(); return prior;
        }
      },
    });
    claim = () => h.core.setRuntimeContext({ ...h.core.getRuntimeContext(), isAnonymous: false, expiresAt: null });
    h.core.stateSet("data", "saved");
    for (let i = 0; i < 3; i++) {
      await h.core.runAlarm();
      expect(h.getAlarmAt()).toBeGreaterThan(h.getNow());
      expect(h.core.stateGet("data")?.value).toBe("saved");
      h.setNow(h.getAlarmAt()!);
    }
    await h.core.runAlarm();
    expect(h.core.getRuntimeContext().isAnonymous).toBe(false);
    expect(h.core.stateGet("data")?.value).toBe("saved");
    expect(h.getAlarmAt()).toBeNull();
  });

  test("suspended project cancels alarm without executing jobs", async () => {
    const h = createHarness({ status: "active" });
    await h.core.scheduleJob({ name: "j1", delayMs: 1_000 });
    expect(h.getAlarmAt()).not.toBeNull();

    // Suspend project context and fire alarm
    h.core.setRuntimeContext({ ...h.core.getRuntimeContext(), status: "suspended" }, true);
    h.advance(2_000);
    const res = await h.core.runAlarm();
    expect(res).toEqual({ ran: 0, succeeded: 0, failed: 0 });
    expect(h.getAlarmAt()).toBeNull();
  });

  test("counts pending multipart bytes across concurrent uploads, caps open multiparts, and enforces WS frame rate limit", async () => {
    const h = createHarness({
      isAnonymous: true,
      limits: { maxStorageBytes: 100 },
    });

    // Anonymous sandbox allows at most 2 concurrent open multipart uploads
    const mp1 = await h.core.storageCreateMultipart({ contentType: "application/octet-stream" });
    const mp2 = await h.core.storageCreateMultipart({ contentType: "application/octet-stream" });
    await expect(
      h.core.storageCreateMultipart({ contentType: "application/octet-stream" }),
    ).rejects.toThrow(/Too many concurrent open multipart uploads/i);

    // Upload 60 bytes to mp1, then 50 bytes to mp2 -> combined 110 > 100 rejected with 429
    await h.core.storageUploadMultipartPart({
      uploadId: mp1.uploadId,
      partNumber: 1,
      bytes: new Uint8Array(60),
    });
    await expect(
      h.core.storageUploadMultipartPart({
        uploadId: mp2.uploadId,
        partNumber: 1,
        bytes: new Uint8Array(50),
      }),
    ).rejects.toThrow(/storage quota exceeded/i);

    // Expired multiparts are cleaned up automatically on alarm
    h.advance(25 * 60 * 60 * 1000);
    await h.core.runAlarm();
    // Can now open a fresh multipart upload
    const mp3 = await h.core.storageCreateMultipart({ contentType: "application/octet-stream" });
    expect(mp3.uploadId).toBeTruthy();

    // Per-socket WebSocket message rate limit (60 frames / 10s, disconnect > 180)
    const ws = h.connect({ id: "flooder" });
    ws.clear();
    for (let i = 0; i < 65; i++) {
      await h.core.onMessage(ws, JSON.stringify({ type: "ping" }));
    }
    expect(ws.messages().some((m) => m.type === "error" && m.code === "limit_exceeded")).toBe(true);
    for (let i = 0; i < 125; i++) {
      await h.core.onMessage(ws, JSON.stringify({ type: "ping" }));
    }
    expect(ws.closed).toBe(true);
  });

  test("enforces single-use signed upload tokens, clamps maxBytes, and closes open WS on suspension", async () => {
    const h = createHarness({
      limits: { maxStorageBytes: 1024 },
    });

    // Requested maxBytes above tier quota is clamped to maxStorageBytes
    const signed = await h.core.storageGenerateUploadUrl({
      contentType: "text/plain",
      maxBytes: 999_999,
      baseUrl: "https://api.andromedus.dev/v1/projects/acme",
    });
    expect(signed.maxBytes).toBe(1024);

    // 1st upload with signed token succeeds
    const uploaded = await h.core.storageHandleSignedUpload({
      token: signed.token,
      isSecretAuthed: false,
      bytes: new TextEncoder().encode("hello"),
      contentType: "text/plain",
    });
    expect(uploaded.storageId).toMatch(/^st_/);

    // Replaying the same signed upload token fails with 401 unauthorized
    await expect(
      h.core.storageHandleSignedUpload({
        token: signed.token,
        isSecretAuthed: false,
        bytes: new TextEncoder().encode("replay"),
        contentType: "text/plain",
      }),
    ).rejects.toThrow(/already been used/i);

    // Suspending project immediately closes open sockets on next frame or disconnectAllSockets
    const ws = h.connect({ id: "active-user" });
    expect(ws.closed).toBe(false);
    h.core.setRuntimeContext({ ...h.core.getRuntimeContext(), status: "suspended" }, true);
    await h.core.onMessage(ws, JSON.stringify({ type: "ping" }));
    expect(ws.closed).toBe(true);
  });

  test("Wave 4: blocks prototype pollution topics, enforces internal topic auth, and revokes expired WS JWTs on broadcast/presence", async () => {
    const h = createHarness({ authMode: "hs256" });
    const anonWs = h.connect(null);
    const authedWs = h.connect({ id: "u1", name: "Alice" }, h.getNow() + 10_000);
    anonWs.clear();
    authedWs.clear();

    // Prototype pollution topic names rejected
    for (const bad of ["__proto__", "constructor", "prototype", "toString", "valueOf", "hasOwnProperty"]) {
      await h.core.onMessage(authedWs, JSON.stringify({ type: "subscribe", topic: bad }));
      expect(authedWs.messages().at(-1)).toMatchObject({ type: "error", code: "invalid" });
    }
    expect(h.core.peersForTopic("toString")).toEqual([]);
    expect(h.core.peersForTopic("constructor")).toEqual([]);

    // Non-open project rejects unauthenticated subscribes to workflow:*, __fn:table:*, __fn:sub:*
    for (const protectedTopic of ["workflow:wf-1", "__fn:table:todos", "__fn:sub:s_1234567890abcdef"]) {
      anonWs.clear();
      await h.core.onMessage(anonWs, JSON.stringify({ type: "subscribe", topic: protectedTopic }));
      expect(anonWs.messages().at(-1)).toMatchObject({ type: "error", code: "forbidden", topic: protectedTopic });
    }

    // Even open-mode projects require auth for workflow:*
    const openH = createHarness({ authMode: "open" });
    const openAnon = openH.connect(null);
    openAnon.clear();
    await openH.core.onMessage(openAnon, JSON.stringify({ type: "subscribe", topic: "workflow:wf-open" }));
    expect(openAnon.messages().at(-1)).toMatchObject({ type: "error", code: "forbidden", topic: "workflow:wf-open" });

    // Authed socket subscribes to protected topic & sets presence, then JWT expires
    authedWs.clear();
    await h.core.onMessage(authedWs, JSON.stringify({ type: "subscribe", topic: "private:room" }));
    await h.core.onMessage(authedWs, JSON.stringify({ type: "presence", topic: "private:room", data: { typing: true } }));
    expect(h.core.peersForTopic("private:room")).toHaveLength(1);

    // Advance past JWT expiry -> broadcast revokes topic and skips delivery
    h.advance(15_000);
    authedWs.clear();
    const pub = h.core.publish("private:room", "secret", { msg: "classified" });
    expect(pub.delivered).toBe(0);
    expect(authedWs.messages().some((m) => m.type === "event")).toBe(false);
    expect(authedWs.messages().some((m) => m.type === "unsubscribed" && m.topic === "private:room")).toBe(true);

    // Already-subscribed presence update after expiry is also rejected & revoked
    const expWs = h.connect({ id: "u2" }, h.getNow() + 5_000);
    await h.core.onMessage(expWs, JSON.stringify({ type: "subscribe", topic: "auth:chat" }));
    h.advance(6_000);
    expWs.clear();
    await h.core.onMessage(expWs, JSON.stringify({ type: "presence", topic: "auth:chat", data: { ok: true } }));
    expect(expWs.messages().at(-1)).toMatchObject({ type: "error", code: "unauthorized", topic: "auth:chat" });
    expect(expWs.getAttachment()?.topics).not.toContain("auth:chat");
  });

  test("Wave 4: WS hardening (literal null frame, no since replay when subscribed, 512B presence cap, pre-parse rate limit)", async () => {
    const h = createHarness();
    const ws = h.connect({ id: "u1" });
    ws.clear();

    // Literal "null" and JSON arrays return invalid error instead of throwing
    await h.core.onMessage(ws, "null");
    expect(ws.messages().at(-1)).toMatchObject({ type: "error", code: "invalid" });
    await h.core.onMessage(ws, "[1,2,3]");
    expect(ws.messages().at(-1)).toMatchObject({ type: "error", code: "invalid" });

    // Presence data > 512 bytes rejected
    await h.core.onMessage(ws, JSON.stringify({ type: "presence", topic: "room:p", data: { blob: "x".repeat(600) } }));
    expect(ws.messages().at(-1)).toMatchObject({ type: "error", code: "payload_too_large" });

    // Re-subscribing to already-subscribed topic with `since` does NOT replay events
    h.core.publish("room:replay", "tick", { n: 1 });
    h.core.publish("room:replay", "tick", { n: 2 });
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "room:replay" }));
    ws.clear();
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "room:replay", since: 1 }));
    expect(ws.messages().some((m) => m.type === "event")).toBe(false);

    // Rate limit runs before JSON parse / payload size check (invalid frames count toward disconnect)
    const spamWs = h.connect({ id: "spammer" });
    for (let i = 0; i < 185; i++) {
      await h.core.onMessage(spamWs, "{not-valid-json");
    }
    expect(spamWs.closed).toBe(true);
  });

  test("Wave 4: closes concurrent R2 quota bypass, multipart clobbering, forged ETags, and >50% SQLite multipart completion", async () => {
    // 1. Concurrent R2 uploads reserve in-flight bytes synchronously before await
    let putCalls = 0;
    const r2Objects = new Map<string, Uint8Array>();
    const deletedKeys: string[] = [];
    const r2Multiparts = new Map<string, Map<number, { etag: string; bytes: Uint8Array }>>();
    const mockR2 = {
      put: async (key: string, value: Uint8Array) => {
        putCalls += 1;
        await new Promise((r) => setTimeout(r, 10));
        r2Objects.set(key, value);
        return { key, size: value.byteLength, etag: `etag_${putCalls}` };
      },
      get: async (key: string) => {
        const bytes = r2Objects.get(key);
        if (!bytes) return null;
        return { arrayBuffer: async () => bytes.buffer };
      },
      delete: async (keys: string | string[]) => {
        const list = Array.isArray(keys) ? keys : [keys];
        for (const k of list) {
          deletedKeys.push(k);
          r2Objects.delete(k);
        }
      },
      createMultipartUpload: async (key: string) => {
        const uploadId = `r2_up_${crypto.randomUUID()}`;
        r2Multiparts.set(uploadId, new Map());
        return { key, uploadId };
      },
      resumeMultipartUpload: (key: string, uploadId: string) => ({
        uploadPart: async (partNumber: number, data: Uint8Array) => {
          // Stagger completion so concurrent uploads overlap across await
          await new Promise((r) => setTimeout(r, partNumber === 1 ? 15 : 5));
          const etag = `etag_p${partNumber}`;
          r2Multiparts.get(uploadId)?.set(partNumber, { etag, bytes: data });
          return { partNumber, etag };
        },
        complete: async (parts: Array<{ partNumber: number; etag: string }>) => {
          const map = r2Multiparts.get(uploadId)!;
          let size = 0;
          for (const p of parts) {
            size += map.get(p.partNumber)?.bytes.byteLength ?? 0;
          }
          r2Objects.set(key, new Uint8Array(size));
          return { key, size, etag: "completed_etag" };
        },
        abort: async () => {
          r2Multiparts.delete(uploadId);
        },
      }),
    } as unknown as R2Bucket;

    let fakeDbBytes = 0;
    const h = createHarness({
      limits: { maxStorageBytes: 100 },
      storageBucket: mockR2,
      getDatabaseSize: () => fakeDbBytes,
    });

    // Two concurrent 60-byte uploads (total 120 > 100): one MUST succeed and one MUST fail with 429
    const [r1, r2] = await Promise.allSettled([
      h.core.storageHandleSignedUpload({ isSecretAuthed: true, bytes: new Uint8Array(60), contentType: "application/octet-stream" }),
      h.core.storageHandleSignedUpload({ isSecretAuthed: true, bytes: new Uint8Array(60), contentType: "application/octet-stream" }),
    ]);
    const fulfilled = [r1, r2].filter((r) => r.status === "fulfilled");
    const rejected = [r1, r2].filter((r) => r.status === "rejected");
    expect(fulfilled).toHaveLength(1);
    expect(rejected).toHaveLength(1);

    // Combined R2 (60B) + SQLite DB (50B) = 110B > 100B blocks new SQLite writes too
    fakeDbBytes = 50;
    expect(() => h.core.stateSet("k", { v: 1 })).toThrow(/storage quota exceeded/i);
    fakeDbBytes = 0;

    // Delete first file so we have full 100B quota for multipart tests
    const uploadedMeta = (fulfilled[0] as PromiseFulfilledResult<{ storageId: string }>).value;
    await h.core.storageDeleteFile(uploadedMeta.storageId);

    // Concurrent multipart part uploads do NOT clobber each other's parts_json
    const mp = await h.core.storageCreateMultipart({ contentType: "application/octet-stream" });
    const [p1, p2] = await Promise.all([
      h.core.storageUploadMultipartPart({ uploadId: mp.uploadId, partNumber: 1, bytes: new Uint8Array(30) }),
      h.core.storageUploadMultipartPart({ uploadId: mp.uploadId, partNumber: 2, bytes: new Uint8Array(30) }),
    ]);
    expect(p1.etag).toBe("etag_p1");
    expect(p2.etag).toBe("etag_p2");

    // Completing with untracked/forged ETag is rejected with 400
    await expect(
      h.core.storageCompleteMultipart({
        uploadId: mp.uploadId,
        parts: [{ partNumber: 1, etag: "forged_etag" }],
      }),
    ).rejects.toThrow(/does not match any tracked uploaded part/i);

    // Completing with legitimate parts succeeds (60 bytes > 50% of 100B quota!)
    const completed = await h.core.storageCompleteMultipart({
      uploadId: mp.uploadId,
      parts: [
        { partNumber: 1, etag: p1.etag },
        { partNumber: 2, etag: p2.etag },
      ],
    });
    expect(completed.sizeBytes).toBe(60);

    // Purge batches R2 deletes
    deletedKeys.length = 0;
    const purged = await h.core.purgeAllData();
    expect(purged.deletedR2Objects).toBe(1);
    expect(deletedKeys).toHaveLength(1);

    // SQLite fallback multipart completion > 50% of quota succeeds (no double-counting own parts)
    const sqliteH = createHarness({ limits: { maxStorageBytes: 100 } });
    const smp = await sqliteH.core.storageCreateMultipart({ contentType: "application/octet-stream" });
    await sqliteH.core.storageUploadMultipartPart({ uploadId: smp.uploadId, partNumber: 1, bytes: new Uint8Array(40) });
    await sqliteH.core.storageUploadMultipartPart({ uploadId: smp.uploadId, partNumber: 2, bytes: new Uint8Array(40) });
    const sCompleted = await sqliteH.core.storageCompleteMultipart({ uploadId: smp.uploadId });
    expect(sCompleted.sizeBytes).toBe(80);
  });

  test("Wave 4: meters previously unmetered write paths, clamps NaN limits, enforces callback replay/attempt checks, and preserves sandbox expiry alarm on suspend", async () => {
    const h = createHarness({ limits: { monthlyEvents: 100, maxPendingJobs: 2 } });

    // NaN limits are safely clamped instead of passing NULL to SQLite LIMIT
    for (let i = 0; i < 5; i++) {
      h.core.stateSet(`k${i}`, { i });
      h.core.stateAppendLog("log1", { i }, { maxItems: Number.NaN });
    }
    expect(h.core.stateList("", Number.NaN).length).toBe(5);
    expect(h.core.stateGetLog("log1", Number.NaN).length).toBe(5);
    expect(h.core.listJobs({ limit: Number.NaN })).toEqual([]);
    expect(h.core.queueListDeadLetters("q1", Number.NaN)).toEqual([]);

    // Metering on applySchema, registerReactiveSubscription (plus 16 KiB cap), workflowSendEvent
    const beforeSchemaEvents = h.core.getMonthlyEventsUsed();
    h.core.applySchema({
      version: 1,
      tables: [{ name: "items", columns: [{ name: "title", sqlType: "TEXT", optional: false, nullable: false }], indexes: [] }],
    });
    expect(h.core.getMonthlyEventsUsed()).toBe(beforeSchemaEvents + 1);

    const beforeSubEvents = h.core.getMonthlyEventsUsed();
    h.core.registerReactiveSubscription({ dependencies: [{ kind: "point", table: "items", id: "1" }] });
    expect(h.core.getMonthlyEventsUsed()).toBe(beforeSubEvents + 1);

    // Oversized reactive subscription (> 16 KiB) rejected
    expect(() =>
      h.core.registerReactiveSubscription({
        dependencies: [{ kind: "scan", table: "items", where: { huge: "x".repeat(20_000) } }],
      }),
    ).toThrow(/exceeds/i);

    // scheduleJob enforces maxPendingJobs when re-scheduling a canceled job ID & caps id length
    await expect(h.core.scheduleJob({ id: "x".repeat(129), name: "j" })).rejects.toThrow(/max 128 chars/i);
    await h.core.scheduleJob({ id: "j1", name: "j", delayMs: 60_000 });
    await h.core.scheduleJob({ id: "j2", name: "j", delayMs: 60_000 });
    await h.core.cancelJob("j1");
    await h.core.scheduleJob({ id: "j3", name: "j", delayMs: 60_000 });
    // Now 2 pending (j2, j3) -> re-scheduling canceled j1 must hit maxPendingJobs=2!
    await expect(h.core.scheduleJob({ id: "j1", name: "j", delayMs: 60_000 })).rejects.toThrow(/Too many pending jobs/i);

    // External workflow callback rejects replay (409), stale attempt token (401), and caps timeout to 24h
    const wfH = createHarness({
      fetchImpl: (async () => new Response("ok", { status: 200 })) as unknown as typeof fetch,
    });
    await wfH.core.workflowCreate({ id: "wf-cb-1", name: "ext-wf" });
    const d1 = await wfH.core.workflowDispatchExternal({
      id: "wf-cb-1",
      stepName: "step1",
      url: "https://compute.example.com/run",
      timeoutMs: 365 * 24 * 60 * 60 * 1000, // 1 year -> clamped to 24h
    });
    expect(d1.timeoutAt - wfH.getNow()).toBe(24 * 60 * 60 * 1000);

    // Dispatch attempt 2 -> attempt 1 token becomes stale (401)
    const d2 = await wfH.core.workflowDispatchExternal({
      id: "wf-cb-1",
      stepName: "step1",
      url: "https://compute.example.com/run",
    });
    await expect(
      wfH.core.workflowCompleteCallback({
        id: "wf-cb-1",
        stepName: "step1",
        token: d1.callbackToken,
        isSecretAuthed: false,
        ok: true,
        output: { stale: true },
      }),
    ).rejects.toThrow(/attempt does not match/i);

    // Attempt 2 token succeeds once, then replay returns 409 conflict
    const done = await wfH.core.workflowCompleteCallback({
      id: "wf-cb-1",
      stepName: "step1",
      token: d2.callbackToken,
      isSecretAuthed: false,
      ok: true,
      output: { ok: 1 },
    });
    expect(done.status).toBe("running");
    await expect(
      wfH.core.workflowCompleteCallback({
        id: "wf-cb-1",
        stepName: "step1",
        token: d2.callbackToken,
        isSecretAuthed: false,
        ok: true,
        output: { replay: true },
      }),
    ).rejects.toThrow(/not awaiting an external callback/i);

    // Anonymous sandbox preserves expiry self-destruct alarm when suspended
    const expTime = 1_750_000_000_000 + 60_000;
    const anonH = createHarness({
      nowStart: 1_750_000_000_000,
      isAnonymous: true,
      expiresAt: new Date(expTime).toISOString(),
    });
    await anonH.core.handleRpc(
      new Request("https://durango-live.internal/__live/disconnect", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ suspend: true }),
      }),
    );
    expect(anonH.getAlarmAt()).toBe(expTime);
  });

  test("Wave 5: eliminates alarm spin loop on over-quota waiting workflows, scheduled jobs, and queue retries", async () => {
    // 1. Timed-out waiting workflows + queued workflows over quota bulk-defer to now + MAX_BACKOFF_MS (1h)
    const wfHandlers = new Map<string, WorkflowHandler>([
      [
        "wait-wf",
        async (_ev, step) => {
          await step.waitForEvent("wait-sig", { type: "go", timeout: "5s" });
          return { ok: true };
        },
      ],
    ]);
    const wfH = createHarness({
      nowStart: 1_750_000_000_000,
      limits: { monthlyEvents: 10 },
      workflowHandlers: wfHandlers,
    });
    // Create 2 workflows and run them into 'waiting' with 5s timeout
    await wfH.core.workflowCreate({ id: "wf-w1", name: "wait-wf" });
    await wfH.core.workflowCreate({ id: "wf-w2", name: "wait-wf" });
    await wfH.core.runAlarm();
    expect(wfH.core.workflowGet("wf-w1")?.status).toBe("waiting");
    expect(wfH.core.workflowGet("wf-w2")?.status).toBe("waiting");
    // Exhaust remaining quota completely
    while (wfH.core.getMonthlyEventsUsed() < 10) {
      wfH.core.publish("t", "e", {});
    }
    expect(wfH.core.getMonthlyEventsUsed()).toBe(10);

    // Advance past waiting_timeout_at and trigger alarm -> must bulk-defer BOTH waiting workflows by 1h (NO spin at now!)
    wfH.advance(10_000);
    const alarmNow = wfH.getNow();
    const wfRes = await wfH.core.runAlarm();
    expect(wfRes.failed).toBeGreaterThanOrEqual(1);
    const w1After = wfH.core.workflowGet("wf-w1")!;
    const w2After = wfH.core.workflowGet("wf-w2")!;
    expect(w1After.waitingTimeoutAt).toBe(alarmNow + 60 * 60_000);
    expect(w2After.waitingTimeoutAt).toBe(alarmNow + 60 * 60_000);
    expect(wfH.getAlarmAt()).toBe(alarmNow + 60 * 60_000);

    // 2. Multiple due recurring scheduled jobs over quota bulk-defer ALL due jobs to now + 1h
    const jobH = createHarness({
      nowStart: 1_750_000_000_000,
      limits: { monthlyEvents: 2 },
      jobHandlers: new Map([["tick", () => {}]]),
    });
    await jobH.core.scheduleJob({ id: "j-a", name: "tick", intervalMs: 10_000 });
    await jobH.core.scheduleJob({ id: "j-b", name: "tick", intervalMs: 10_000 });
    expect(jobH.core.getMonthlyEventsUsed()).toBe(2);
    jobH.advance(15_000);
    const jobAlarmNow = jobH.getNow();
    await jobH.core.runAlarm();
    expect(jobH.getAlarmAt()).toBe(jobAlarmNow + 60 * 60_000);
    expect(jobH.core.getJob("j-a")?.runAt).toBe(jobAlarmNow + 60 * 60_000);
    expect(jobH.core.getJob("j-b")?.runAt).toBe(jobAlarmNow + 60 * 60_000);

    // 3. Queue retries (nextAttempts > 1) are metered and bulk-deferred on quota error without spinning
    let queueHandlerRuns = 0;
    const queueHandlers = new Map<string, LocalQueueDefinition>([
      [
        "emails",
        {
          retryDelaySeconds: 1,
          backoff: "constant",
          handler: async (batch) => {
            queueHandlerRuns += 1;
            batch.retryAll({ delaySeconds: 1 });
          },
        },
      ],
    ]);
    const qH = createHarness({
      nowStart: 1_750_000_000_000,
      limits: { monthlyEvents: 2 },
      queueHandlers,
    });
    await qH.core.queueSend({ queue: "emails", body: { n: 1 } });
    await qH.core.queueSend({ queue: "emails", body: { n: 2 } });
    expect(qH.core.getMonthlyEventsUsed()).toBe(2);
    // First attempt runs (metered on enqueue) and retries with 1s delay
    await qH.core.runAlarm();
    expect(queueHandlerRuns).toBe(1);
    // Advance 2s -> retry attempt (nextAttempts = 2) hits monthlyEvents=2 cap & bulk-defers BOTH messages by 1h
    qH.advance(2_000);
    const qAlarmNow = qH.getNow();
    await qH.core.runAlarm();
    expect(queueHandlerRuns).toBe(1); // retry did NOT run over quota
    expect(qH.getAlarmAt()).toBe(qAlarmNow + 60 * 60_000);
  });

  test("Wave 5: enforces REPLACE() 4 KiB param cap, atomic dbMutate rollback on storage overshoot, execBounded 4 MiB byte cap, and bounded createSnapshot", () => {
    let fakeDbBytes = 64 * 1024;
    const h = createHarness({
      limits: { maxStorageBytes: 128 * 1024, maxPayloadBytes: 64 * 1024 },
      getDatabaseSize: () => fakeDbBytes,
    });
    h.core.applySchema({
      version: 1,
      tables: [
        {
          name: "docs",
          columns: [{ name: "body", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [],
        },
      ],
    });

    // 1. REPLACE() rejects bound string param > 256 bytes on both dbQuery and dbMutate (including SQL comment bypass)
    expect(() =>
      h.core.dbQuery("SELECT REPLACE(?, 'a', ?)", ["a".repeat(300), "b"]),
    ).toThrow(/256 bytes/i);
    expect(() =>
      h.core.dbQuery("SELECT length(replace/*x*/(?, 'a', ?))", ["a".repeat(300), "b".repeat(300)]),
    ).toThrow(/256 bytes/i);
    expect(() =>
      h.core.dbMutate([
        { sql: "INSERT INTO docs (_id, _creationTime, body) VALUES ('d1', 1, REPLACE(?, 'a', 'b'))", params: ["a".repeat(300)] },
      ]),
    ).toThrow(/256 bytes/i);

    // 2. dbMutate rolls back atomically via transactionSync when post-statement storage budget is exceeded
    const realSql = createSqliteBackend();
    let dynamicDbBytes = 64 * 1024;
    const txH = createHarness({
      sql: {
        exec: <T extends Record<string, unknown>>(q: string, ...p: unknown[]) => {
          const res = realSql.exec<T>(q, ...p);
          if (/INSERT INTO docs/i.test(q)) {
            dynamicDbBytes = 256 * 1024; // simulate SQLite page growth overshooting 128 KiB limit
          }
          return res;
        },
        execBounded: <T extends Record<string, unknown>>(maxRows: number, q: string, ...p: unknown[]) => {
          const res = realSql.execBounded!<T>(maxRows, q, ...p);
          if (/INSERT INTO docs/i.test(q)) {
            dynamicDbBytes = 256 * 1024;
          }
          return res;
        },
        transactionSync: <T>(fn: () => T) => realSql.transactionSync!(fn),
      },
      limits: { maxStorageBytes: 128 * 1024 },
      getDatabaseSize: () => dynamicDbBytes,
    });
    txH.core.applySchema({
      version: 1,
      tables: [{ name: "docs", columns: [{ name: "body", sqlType: "TEXT", optional: false, nullable: false }], indexes: [] }],
    });
    expect(() =>
      txH.core.dbMutate([
        { sql: "INSERT INTO docs (_id, _creationTime, body) VALUES ('d_roll', 1, ?)", params: ["hello"] },
      ]),
    ).toThrow(/storage quota exceeded/i);
    // Reset dynamicDbBytes to query and verify the oversized row was rolled back!
    dynamicDbBytes = 64 * 1024;
    expect(txH.core.dbQuery("SELECT * FROM docs").rows).toEqual([]);

    // 3. execBounded cumulative 4 MiB result byte cap (tested on BOTH streaming execBounded AND fallback loop)
    for (const omitExecBounded of [false, true]) {
      const capH = createHarness({
        sql: createSqliteBackend({ omitExecBounded }),
        limits: { maxStorageBytes: 64 * 1024 * 1024, maxPayloadBytes: 512 * 1024 },
      });
      capH.core.applySchema({
        version: 1,
        tables: [{ name: "blobs", columns: [{ name: "data", sqlType: "TEXT", optional: false, nullable: false }], indexes: [] }],
      });
      const chunk30k = "z".repeat(30_000);
      // 15 rows -> 15 * 15 = 225 joined rows * 60 KB ~= 13.5 MiB > 4 MiB cap (yet < 5,000 rows!)
      const inserts = Array.from({ length: 15 }, (_, i) => ({
        sql: "INSERT INTO blobs (_id, _creationTime, data) VALUES (?, ?, ?)",
        params: [`b_${i}`, i + 1, chunk30k],
      }));
      capH.core.dbMutate(inserts);
      expect(() =>
        capH.core.dbQuery("SELECT a.data AS d1, b.data AS d2 FROM blobs a, blobs b"),
      ).toThrow(/exceeded maximum allowed size/i);
    }

    // 4. createSnapshot aborts early via bounded row iteration when estimated bytes exceed maxSnapshotBytes
    const snapH = createHarness({
      limits: { maxStorageBytes: 20_000, maxPayloadBytes: 64 * 1024 },
    });
    snapH.core.applySchema({
      version: 1,
      tables: [{ name: "notes", columns: [{ name: "body", sqlType: "TEXT", optional: false, nullable: false }], indexes: [] }],
    });
    for (let i = 0; i < 6; i++) {
      snapH.core.dbMutate([
        { sql: "INSERT INTO notes (_id, _creationTime, body) VALUES (?, ?, ?)", params: [`n_${i}`, i + 1, "m".repeat(5_000)] },
      ]);
    }
    expect(() => snapH.core.createSnapshot("too-big")).toThrow(/exceeds maximum allowed snapshot payload/i);
  });

  test("Wave 5: revokes expired WS JWTs on public topics when allowAnonymous=false and strips expired presence metadata", async () => {
    const h = createHarness({
      authMode: "hs256",
      allowAnonymous: false,
      nowStart: 1_750_000_000_000,
    });
    const alice: LiveUser = { id: "alice", name: "Alice" };
    const bob: LiveUser = { id: "bob", name: "Bob" };

    // Alice connects with JWT expiring in 5s; Bob has non-expiring JWT
    const wsAlice = h.connect(alice, h.getNow() + 5_000);
    const wsBob = h.connect(bob, null);
    await h.core.onMessage(wsAlice, JSON.stringify({ type: "subscribe", topic: "room:general" }));
    await h.core.onMessage(wsAlice, JSON.stringify({ type: "presence", topic: "room:general", data: { status: "here" } }));
    await h.core.onMessage(wsBob, JSON.stringify({ type: "subscribe", topic: "room:general" }));
    expect(h.core.peersForTopic("room:general").map((p) => p.userId)).toEqual(["alice"]);

    // Advance past Alice's JWT expiration
    h.advance(10_000);
    wsAlice.clear();
    wsBob.clear();

    // peersForTopic immediately excludes expired Alice when allowAnonymous=false
    expect(h.core.peersForTopic("room:general")).toEqual([]);

    // Publishing to public topic "room:general" revokes Alice's subscription and does NOT deliver
    const res = h.core.publish("room:general", "msg", { text: "secret-to-authed" });
    expect(res.delivered).toBe(1);
    expect(wsAlice.messages().some((m) => m.type === "event")).toBe(false);
    expect(wsAlice.messages().some((m) => m.type === "unsubscribed" && m.topic === "room:general")).toBe(true);
    expect(wsBob.messages().some((m) => m.type === "event")).toBe(true);

    // Expired Alice cannot re-subscribe or send presence on public topic when allowAnonymous=false
    wsAlice.clear();
    await h.core.onMessage(wsAlice, JSON.stringify({ type: "subscribe", topic: "room:general" }));
    expect(wsAlice.messages()[0]).toMatchObject({ type: "error", code: "unauthorized", topic: "room:general" });
    wsAlice.clear();
    await h.core.onMessage(wsAlice, JSON.stringify({ type: "presence", topic: "room:general", data: { status: "back" } }));
    expect(wsAlice.messages()[0]).toMatchObject({ type: "error", code: "unauthorized", topic: "room:general" });

    // Even when allowAnonymous=true, peersForTopic strips expired user metadata so att.user never leaks
    const openAnonH = createHarness({
      authMode: "hs256",
      allowAnonymous: true,
      nowStart: 1_750_000_000_000,
    });
    const wsExp = openAnonH.connect(alice, openAnonH.getNow() + 5_000);
    await openAnonH.core.onMessage(wsExp, JSON.stringify({ type: "presence", topic: "room:public", data: { x: 1 } }));
    expect(openAnonH.core.peersForTopic("room:public")[0]?.userId).toBe("alice");
    openAnonH.advance(10_000);
    const peersAfterExp = openAnonH.core.peersForTopic("room:public");
    expect(peersAfterExp).toHaveLength(1);
    expect(peersAfterExp[0]?.userId).toBeUndefined();
    expect(peersAfterExp[0]?.name).toBeUndefined();
  });

  test("workflowDispatchExternal drops headers that claim a client identity and keeps the rest", async () => {
    let sent = new Headers();
    const h = createHarness({
      fetchImpl: (async (_url: string, init?: RequestInit) => {
        sent = new Headers(init?.headers);
        return new Response("ok");
      }) as unknown as typeof fetch,
    });
    const identity = [
      "X-Real-IP", "x-client-ip", "True-Client-IP", "Forwarded", "X-Forwarded-For", "x-forwarded-host",
      "x-forwarded-proto", "CF-Connecting-IP", "cf-connecting-ipv6", "cf-pseudo-ipv4", "cf-ipcountry",
      "x-amd-client-ip", "x-amd-proof", "x-durango-origin-secret",
    ];
    const ordinary = {
      authorization: "Bearer customer", "x-api-key": "k", "x-request-id": "r",
      "CF-Access-Client-Id": "id", "CF-Access-Client-Secret": "secret",
    };
    await h.core.workflowCreate({ id: "wf-headers", name: "ext" });
    await h.core.workflowDispatchExternal({
      id: "wf-headers",
      stepName: "run",
      url: "https://compute.example.com/run",
      headers: { ...Object.fromEntries(identity.map((name) => [name, "203.0.113.7"])), ...ordinary },
    });
    expect(identity.filter((name) => sent.has(name))).toEqual([]);
    for (const [name, value] of Object.entries(ordinary)) expect(sent.get(name)).toBe(value);
    expect(sent.get("x-andromedus-signature")).toBeTruthy();
  });

  test("Wave 5: meters workflowDispatchExternal, enforces 200-step cap & waiting_step_name check, hardens SQLite multipart & cron caps", async () => {
    // 1. workflowDispatchExternal metering + quota enforcement + waiting_step_name callback guard + 200-step cap
    let quotaFetchCount = 0;
    const quotaWfH = createHarness({
      limits: { monthlyEvents: 2 },
      fetchImpl: (async () => {
        quotaFetchCount += 1;
        return new Response("ok", { status: 200 });
      }) as unknown as typeof fetch,
    });
    await quotaWfH.core.workflowCreate({ id: "wf-quota", name: "ext" }); // consumes 2 events (create + status publish)
    await expect(
      quotaWfH.core.workflowDispatchExternal({
        id: "wf-quota",
        stepName: "blockedStep",
        url: "https://compute.example.com/a",
      }),
    ).rejects.toThrow(/Monthly event quota exceeded/i);
    expect(quotaFetchCount).toBe(0);

    const wfH = createHarness({
      limits: { monthlyEvents: 1000 },
      fetchImpl: (async () => new Response("ok", { status: 200 })) as unknown as typeof fetch,
    });
    await wfH.core.workflowCreate({ id: "wf-ext", name: "ext" });
    const usedBefore = wfH.core.getMonthlyEventsUsed();
    const stepA = await wfH.core.workflowDispatchExternal({
      id: "wf-ext",
      stepName: "stepA",
      url: "https://compute.example.com/a",
    });
    expect(wfH.core.getMonthlyEventsUsed()).toBeGreaterThanOrEqual(usedBefore + 1);

    // Dispatch stepB -> wf.waiting_step_name is now "stepB"; callback for stale stepA must fail with 409 conflict
    await wfH.core.workflowDispatchExternal({
      id: "wf-ext",
      stepName: "stepB",
      url: "https://compute.example.com/b",
    });
    await expect(
      wfH.core.workflowCompleteCallback({
        id: "wf-ext",
        stepName: "stepA",
        token: stepA.callbackToken,
        isSecretAuthed: false,
        ok: true,
        output: { stale: true },
      }),
    ).rejects.toThrow(/not awaiting an external callback/i);

    // Per-instance 200-step cap enforced (2 already created: stepA, stepB -> 198 more allowed, 201st rejected)
    for (let i = 0; i < 198; i++) {
      await wfH.core.workflowDispatchExternal({
        id: "wf-ext",
        stepName: `s_${i}`,
        url: "https://compute.example.com/run",
      });
    }
    await expect(
      wfH.core.workflowDispatchExternal({
        id: "wf-ext",
        stepName: "s_overflow",
        url: "https://compute.example.com/run",
      }),
    ).rejects.toThrow(/maximum step count \(200\)/i);

    // 2. SQLite multipart fallback: duplicate partNumber rejected, expired multipart rejected, and concurrent create cap enforced
    const mpH = createHarness({
      nowStart: 1_750_000_000_000,
      limits: { maxStorageBytes: 200 },
    });
    const mp1 = await mpH.core.storageCreateMultipart({ contentType: "application/octet-stream" });
    const p1 = await mpH.core.storageUploadMultipartPart({
      uploadId: mp1.uploadId,
      partNumber: 1,
      bytes: new Uint8Array(60),
    });
    await expect(
      mpH.core.storageCompleteMultipart({
        uploadId: mp1.uploadId,
        parts: [
          { partNumber: 1, etag: p1.etag },
          { partNumber: 1, etag: p1.etag },
        ],
      }),
    ).rejects.toThrow(/Duplicate multipart partNumber 1/i);

    // Expire multipart -> storageCompleteMultipart rejects at top
    mpH.advance(25 * 60 * 60 * 1000);
    await expect(
      mpH.core.storageCompleteMultipart({ uploadId: mp1.uploadId, parts: [{ partNumber: 1, etag: p1.etag }] }),
    ).rejects.toThrow(/has expired/i);

    // Concurrent storageCreateMultipart respects inFlightMultipartCreates cap (max 2 for anonymous)
    let r2CreateCount = 0;
    const slowR2 = {
      createMultipartUpload: async () => {
        r2CreateCount += 1;
        await new Promise((r) => setTimeout(r, 10));
        return { uploadId: `r2_mpu_${r2CreateCount}` };
      },
    } as unknown as R2Bucket;
    const concH = createHarness({ isAnonymous: true, storageBucket: slowR2 });
    const results = await Promise.allSettled([
      concH.core.storageCreateMultipart({ contentType: "text/plain" }),
      concH.core.storageCreateMultipart({ contentType: "text/plain" }),
      concH.core.storageCreateMultipart({ contentType: "text/plain" }),
      concH.core.storageCreateMultipart({ contentType: "text/plain" }),
    ]);
    const okCount = results.filter((r) => r.status === "fulfilled").length;
    const errCount = results.filter((r) => r.status === "rejected").length;
    expect(okCount).toBe(2);
    expect(errCount).toBe(2);

    // 3. Cron expression length (<= 128) and comma-parts (<= 32) caps
    expect(() => parseCron(`${"1,".repeat(70)}1 * * * *`)).toThrow(/at most 128 characters/i);
    const thirtyThreeParts = Array.from({ length: 33 }, (_, i) => String(i)).join(",");
    expect(() => parseCron(`${thirtyThreeParts} * * * *`)).toThrow(/exceeds maximum comma-separated parts/i);
    expect(parseCron("0,15,30,45 * * * *").minutes.size).toBe(4);
  });

  test("Wave 6: rejects concurrent duplicate upload JTI pre-body, enforces pre-quota chunk abort, meters vector/search scans, and scopes signed download URLs to hub", async () => {
    const h = createHarness({
      hub: "shard-2",
      limits: { maxStorageBytes: 64 * 1024, monthlyEvents: 10 },
    });

    // 1. Concurrent upload using the same single-use upload token fails immediately on the 2nd request before reading body
    const up = await h.core.storageGenerateUploadUrl({
      contentType: "text/plain",
      maxBytes: 1024,
      baseUrl: "https://api.andromedus.dev/v1/projects/acme",
    });
    expect(up.uploadUrl).toContain("hub=shard-2");

    let releaseFirst!: () => void;
    const firstStream = new ReadableStream<Uint8Array>({
      async start(controller) {
        controller.enqueue(new TextEncoder().encode("hello"));
        await new Promise<void>((resolve) => {
          releaseFirst = resolve;
        });
        controller.close();
      },
    });
    let secondPullCount = 0;
    let secondCanceled = false;
    const secondStream = new ReadableStream<Uint8Array>({
      pull(controller) {
        secondPullCount += 1;
        controller.enqueue(new TextEncoder().encode("replay"));
      },
      cancel() {
        secondCanceled = true;
      },
    });

    const p1 = h.core.handleRpc(
      new Request(`https://do.internal/__live/storage/upload?token=${encodeURIComponent(up.token)}`, {
        method: "POST",
        headers: { "content-type": "text/plain" },
        body: firstStream,
      }),
    );
    await new Promise((r) => setTimeout(r, 10));
    const res2 = await h.core.handleRpc(
      new Request(`https://do.internal/__live/storage/upload?token=${encodeURIComponent(up.token)}`, {
        method: "POST",
        headers: { "content-type": "text/plain" },
        body: secondStream,
      }),
    );
    expect(res2.status).toBe(401);
    expect(secondCanceled).toBe(true);
    expect(secondPullCount).toBeLessThanOrEqual(1);
    releaseFirst();
    const res1 = await p1;
    expect(res1.status).toBe(200);
    const uploaded = (await res1.json()) as { storageId: string };

    // 2. Signed download URL includes &hub=shard-2 and rejects mismatched hub
    const signedDl = await h.core.storageGenerateSignedFileUrl({
      storageId: uploaded.storageId,
      baseUrl: "https://api.andromedus.dev/v1/projects/acme",
    });
    expect(signedDl.url).toContain("hub=shard-2");
    const dlOk = await h.core.storageGetFileStream({
      storageId: uploaded.storageId,
      token: signedDl.token,
      isSecretAuthed: false,
    });
    expect(dlOk.metadata.storageId).toBe(uploaded.storageId);

    const wrongHubH = createHarness({ hub: "shard-3" });
    await expect(
      wrongHubH.core.storageGetFileStream({
        storageId: uploaded.storageId,
        token: signedDl.token,
        isSecretAuthed: false,
      }),
    ).rejects.toThrow(/does not match requested file or hub/i);

    // 3. Vector search and full-text search meter monthlyEvents and hydrate full rows for top hits
    const searchH = createHarness({ limits: { monthlyEvents: 20 } });
    searchH.core.applySchema({
      version: 1,
      tables: [
        {
          name: "articles",
          columns: [
            { name: "title", sqlType: "TEXT", optional: false, nullable: false },
            { name: "extra", sqlType: "TEXT", optional: false, nullable: false },
            { name: "vec", sqlType: "JSON", optional: false, nullable: false },
          ],
          indexes: [],
          searchIndexes: [{ name: "by_title", searchField: "title" }],
          vectorIndexes: [{ name: "by_vec", vectorField: "vec", dimensions: 2 }],
        },
      ],
    });
    searchH.core.dbMutate([
      {
        sql: "INSERT INTO articles (_id, _creationTime, title, extra, vec) VALUES (?, ?, ?, ?, ?)",
        params: ["a1", 1, "edge realtime database", "full-doc-payload", JSON.stringify([1, 0])],
      },
    ]);
    const beforeEvents = searchH.core.getMonthlyEventsUsed();
    const vecRes = searchH.core.dbVectorSearch({
      table: "articles",
      indexName: "by_vec",
      vector: [1, 0],
      limit: 5,
    });
    expect(vecRes.hits).toHaveLength(1);
    expect(vecRes.hits[0]!.doc.extra).toBe("full-doc-payload");
    expect(searchH.core.getMonthlyEventsUsed()).toBe(beforeEvents + 1);

    const searchRes = searchH.core.dbSearch({
      table: "articles",
      indexName: "by_title",
      query: "realtime",
      limit: 5,
    });
    expect(searchRes.items).toHaveLength(1);
    expect(searchRes.items[0]!.extra).toBe("full-doc-payload");
    expect(searchH.core.getMonthlyEventsUsed()).toBe(beforeEvents + 2);
  });
});

describe("Hosted handler lifetime and atomic notifications", () => {
  test("a failed raw mutation or restore does not publish or partially replace hosted app data", async () => {
    const sql = createSqliteBackend();
    const { core, connect } = createHarness({ sql });
    core.applySchema({
      version: 1,
      tables: [{ name: "Tasks", indexes: [], columns: [
        { name: "title", sqlType: "TEXT", optional: false, nullable: false },
      ] }],
    });
    sql.exec("INSERT INTO _live_fn_code VALUES (1, 'release', 'code', '{}')");
    const ws = connect({ id: "u1" });
    await core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "__fn:dirty:Tasks" }));
    ws.clear();
    core.dbMutate([{ sql: "INSERT INTO tasks (_id, _creationTime, title) VALUES ('id', 1, 'before')" }]);
    expect(ws.messages()).toHaveLength(1);
    const saved = core.createSnapshot();
    core.dbMutate([{ sql: "UPDATE tasks SET title = 'after'" }]);
    ws.clear();
    // Allow the mutation itself and legacy notification but exhaust quota before
    // the hosted event. The restore has an additional table notification too.
    core.getLimits().monthlyEvents = core.getMonthlyEventsUsed() + 2;
    expect(() => core.dbMutate([{ sql: "DELETE FROM tasks" }])).toThrow(/quota/i);
    expect(() => core.restoreSnapshot(saved.id)).toThrow(/quota/i);
    expect(sql.exec("SELECT title FROM Tasks")).toEqual([{ title: "after" }]);
    expect(ws.messages()).toEqual([]);
    core.getLimits().monthlyEvents += 10;
    core.restoreSnapshot(saved.id);
    expect(sql.exec("SELECT title FROM Tasks")).toEqual([{ title: "before" }]);
    expect(ws.messages()).toHaveLength(1);
  });


  test("rejects a staged write after replacement, then publishes one revision scoped to subscribed tables", async () => {
    let continueOld!: () => void;
    let markStaged!: () => void;
    const blocker = new Promise<void>((resolve) => { continueOld = resolve; });
    const staged = new Promise<void>((resolve) => { markStaged = resolve; });
    const sql = createSqliteBackend();
    const loader = {
      get: (_release: string, getCode: () => WorkerLoaderWorkerCode) => ({
        getEntrypoint() {
          const code = getCode();
          expect(code.globalOutbound).toBeNull();
          expect(code.env).toBeUndefined();
          return {
            describe: async () => JSON.stringify([["tasks:create", "mutation", "public"]]),
            run: async (_input: unknown, database: (operation: string) => string) => {
              for (const table of ["tasks", "other", "privateData"]) {
                database(JSON.stringify({op: "insert", table, value: { title: "staged" }}));
              }
              markStaged();
              await blocker;
              return JSON.stringify({value:true});
            }
          };
        }
      }),
    } as unknown as WorkerLoader;
    const h = createHarness({ functionLoader: loader, sql });
    const request = (route: string, body: unknown) => h.core.handleRpc(new Request("https://test.invalid/__live/fn/" + route, {
      method: "POST", headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" }, body: JSON.stringify(body),
    }));
    const deploy = (version: string) => request("deploy", {
      version, bundle: version, manifest: {
        version, queries: [], actions: [], mutations: [{path:"tasks:create", kind:"mutation", visibility:"public"}],
      },
      schema: { snapshot: { version: 1, tables: ["tasks", "other", "privateData"].map(name => ({
        name, indexes: [], columns: [{ name: "title", sqlType: "TEXT", optional: false, nullable: false }],
      })) } },
    });
    expect((await deploy("v1")).status).toBe(200);
    const ws = h.connect({ id: "u1" });
    for (const table of ["tasks", "other"]) {
      await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "__fn:dirty:" + table }));
    }
    ws.clear();
    const run = () => request("mutation", {call: {path:"tasks:create"}, user:null, server:false});
    const old = run();
    await staged;
    expect((await deploy("v2")).status).toBe(200);
    continueOld();
    expect((await old).status).toBe(409);
    expect(sql.exec("SELECT * FROM tasks")).toEqual([]);
    expect(ws.messages()).toEqual([]);
    expect((await run()).status).toBe(200);
    const events = ws.messages();
    expect(events).toHaveLength(2);
    for (const event of events) {
      expect(event).toMatchObject({kind:"invalidate", payload:{commitSeq:3, tables:["tasks","other"]}});
    }
    expect(sql.exec("SELECT title FROM tasks")).toEqual([{title:"staged"}]);
    expect(h.core.getObsAnalytics().buckets.at(-1)).toMatchObject({ calls: 2, mutations: 2, failures: 1 });
  });
});

test("preview snapshots preserve SQL row values and oversized vector searches fail explicitly", () => {
  const sql = createSqliteBackend();
  const h = createHarness({ sql });
  h.core.applySchema({
    version: 1, tables: [{
      name: "articles",
      columns: [{ name: "vec", sqlType: "JSON", optional: false, nullable: false }],
      indexes: [],
      vectorIndexes: [{ name: "by_vec", vectorField: "vec", dimensions: 2 }],
    }],
  });
  h.core.dbMutate([{
    sql: 'INSERT INTO "articles" ("_id","_creationTime","vec") VALUES (?,?,?)',
    params: ["original", 1, "[0,1]"],
  }]);
  expect(h.core.exportApplication().tables).toEqual({
    articles: [{ _id: "original", _creationTime: 1, vec: "[0,1]" }],
  });
  sql.exec(`WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 5000)
    INSERT INTO articles (_id, _creationTime, vec) SELECT 'row' || n, n, '[1,0]' FROM seq`);
  expect(() => h.core.exportApplication()).toThrow(/5000/);
  expect(() => h.core.dbVectorSearch({ table: "articles", indexName: "by_vec", vector: [1,0], limit: 1 })).toThrow(/5000/);
});

describe("project function analytics", () => {
  const hour = 3_600_000;

  test("compact checkpoints recover only the last durable group and roll up exactly once", () => {
    const sql = createSqliteBackend();
    const opts = { sql, deferObservability: true };
    const h = createHarness(opts);
    const entry = { kind: "query", durationMs: 2, ok: true, detail: {rowsRead: 3, rowsWritten: 0} };
    for (let i = 0; i < 131; i++) h.core.recordExecLog({...entry, target: i % 2 ? "a" : "b"});
    expect(sql.exec("SELECT * FROM _live_function_names")).toHaveLength(0);
    const resumed = createHarness(opts);
    expect(resumed.core.getObsAnalytics().buckets.at(-1)?.queries).toBe(128);
    for (let i = 0; i < 640; i++) resumed.core.recordExecLog({...entry, target:"a"});
    resumed.advance(hour);
    resumed.core.recordExecLog({...entry, target:"a"});
    resumed.core.flushDeferredObservability();
    const final = createHarness({...opts, nowStart: resumed.getNow()}).core.getObsAnalytics();
    expect(final.functions[0]!.rows).toMatchObject([
      {target:"a", calls:705, measured:705, rowsRead:2115}, {target:"b", calls:64, measured:64}
    ]);
    expect(final.buckets.at(-2)?.queries).toBe(768);
    expect(final.buckets.at(-1)?.queries).toBe(1);
  });

  test("idle and dashboard reads reuse one current-hour checkpoint across restarts", () => {
    const sql = createSqliteBackend();
    const opts = { sql, deferObservability: true, nowStart: Date.UTC(2026, 9, 2, 0, 5) };
    const entry = { kind: "mutation", target: "game:save", durationMs: 3, ok: true,
      userId: "a", detail: { rowsRead: 3, rowsWritten: 2 } };
    const started = createHarness(opts);
    // Exercise a mixed hour with both archived and current counters.
    started.core.recordExecLog(entry);
    started.core.flushDeferredObservability();
    started.core.recordExecLog(entry);
    started.core.recordExecLog({ ...entry, ok: false, target: "game:other", detail: undefined });
    started.core.flushDeferredObservability("idle");
    const changes = () => sql.exec("SELECT total_changes() AS n")[0]!.n;
    const before = changes();
    const stats = started.core.getObsAnalytics();
    expect(stats.buckets.at(-1)).toMatchObject({ calls: 3, mutations: 3, failures: 1, authenticatedCalls: 3 });
    expect(stats.functions[0]!.rows).toMatchObject([
      {target:"game:save", calls:2, measured:2, rowsRead:6, rowsWritten:4},
      {target:"game:other", calls:1, failures:1},
    ]);
    expect(started.core.getObsAnalytics()).toEqual(stats);
    started.core.flushDeferredObservability("idle");
    expect(changes()).toBe(before);
    const resumed = createHarness(opts);
    expect(resumed.core.getObsAnalytics()).toEqual(stats);
    expect(sql.exec("SELECT mutations FROM _live_function_hours")).toEqual([{mutations:1}]);
    for (let i=0; i<63; i++) resumed.core.recordExecLog(entry);
    const crashed = createHarness(opts);
    // Two records from the previous idle checkpoint plus 62 reach the
    // existing cumulative 64-call boundary. Only the last call is volatile.
    expect(crashed.core.getObsAnalytics().buckets.at(-1)?.calls).toBe(65);
    crashed.advance(hour);
    crashed.core.recordExecLog(entry);
    const next = crashed.core.getObsAnalytics();
    expect(next.buckets.at(-2)?.calls).toBe(65);
    expect(next.buckets.at(-1)?.calls).toBe(1);
    expect(next.functions[0]!.rows[0]).toMatchObject({target:"game:save", calls:65, measured:65, rowsWritten:130});
    expect(sql.exec("SELECT mutations FROM _live_function_hours")).toEqual([{mutations:65}]);
    crashed.advance(6 * hour);
    expect(crashed.core.getObsAnalytics().functions[0]!.rows).toHaveLength(0);
    expect(crashed.core.getObsAnalytics().functions[1]!.rows).toEqual(next.functions[1]!.rows);
  });

  test("checkpoint recovery keeps the per-hour target limit and ranks active counts before pagination", () => {
    const sql = createSqliteBackend();
    const opts = { sql, deferObservability: true };
    const { core } = createHarness(opts);
    const call = { kind: "query", durationMs: 1, ok: true };
    for (let i=0; i<127; i++) core.recordExecLog({...call, target:"a"+i});
    core.flushDeferredObservability();
    core.recordExecLog({...call, target:"z"});
    core.flushDeferredObservability("idle");
    const resumed = createHarness(opts);
    resumed.core.recordExecLog({...call, target:"z"});
    for (let i=0; i<3; i++) resumed.core.recordExecLog({...call, target:"extra"+i});
    const result = resumed.core.getObsAnalytics().functions[0]!;
    expect(result.truncated).toBe(true);
    expect(result.rows.slice(0, 2)).toMatchObject([{target:"",calls:3},{target:"z",calls:2}]);
    resumed.core.flushDeferredObservability();
    expect(resumed.core.getObsAnalytics().functions[0]).toEqual(result);
  });

  test("a failed rollup leaves the checkpoint retryable", () => {
    const sql = createSqliteBackend();
    const opts = {sql, deferObservability:true};
    const h = createHarness(opts);
    for (let i=0; i<64; i++) h.core.recordExecLog({kind:"query", target:"a", durationMs:1, ok:true, detail:{rowsRead:1, rowsWritten:0}});
    sql.exec("CREATE TRIGGER stop_flush BEFORE INSERT ON _live_function_names BEGIN SELECT RAISE(ABORT,'rollback'); END");
    expect(() => h.core.flushDeferredObservability()).toThrow("rollback");
    sql.exec("DROP TRIGGER stop_flush");
    expect(createHarness(opts).core.getObsAnalytics().buckets.at(-1)?.queries).toBe(64);
  });

  test("hourly counters survive log eviction and hibernation and expire without new traffic", () => {
    const sql = createSqliteBackend();
    const h = createHarness({ sql, nowStart: Date.UTC(2026, 11, 1, 23, 59) });
    const start = h.getNow();
    const firstHour = start - start % hour;
    const common = { target: "tasks:list", durationMs: 3, ok: true };
    h.core.recordExecLog({ ...common, kind: "query", userId: "alice" });
    h.core.recordExecLog({ ...common, kind: "action", ok: false, durationMs: 8 });
    h.core.recordExecLog({ ...common, kind: "db_query" });
    h.advance(hour + 60_000);
    for (let i = 0; i < 501; i++) h.core.recordExecLog({ ...common, kind: "mutation" });
    expect(h.core.getObsLogs({ limit: 500 }).logs).toHaveLength(500);
    const resumed = createHarness({ sql, nowStart: h.getNow() });
    const result = resumed.core.getObsAnalytics();
    expect(result.since).toBe(start);
    expect(result.functions[0]).toEqual({hours:6, since:start, truncated:false, rows:[
      {target:"tasks:list", calls:503, failures:1, durationMs:1514}
    ]});
    expect(result.buckets).toHaveLength(168);
    expect(result.buckets.at(-3)).toEqual({
      ts: firstHour, calls: 2, queries: 1, actions: 1, mutations: 0,
      authenticatedCalls: 1, durationMs: 11, failures: 1,
    });
    expect(result.buckets.at(-2)).toMatchObject({ ts: firstHour + hour, calls: 0 });
    expect(result.buckets.at(-1)).toMatchObject({ mutations: 501, calls: 501, durationMs: 1503 });
    expect(JSON.stringify(result)).not.toContain("alice");
    resumed.advance(hour * 168);
    expect(resumed.core.getObsAnalytics().buckets.every((b) => b.calls === 0)).toBe(true);
    resumed.core.recordExecLog({ ...common, kind: "query" });
    expect(sql.exec("SELECT ts FROM _live_function_hours")).toHaveLength(1);
  });

  test("attributes trace rows by function without counting missing coverage or leaking inputs", () => {
    const sql = createSqliteBackend();
    const h = createHarness({ sql });
    const entry = {kind:"query", target:"a:list", durationMs:2, ok:true};
    h.core.recordExecLog(entry);
    const detail = { rowsRead:7, rowsWritten:1, args:["private-argument"] };
    h.core.recordExecLog({...entry, detail});
    h.core.recordExecLog({...entry, detail});
    h.core.recordExecLog({...entry, target:"b:list", detail});
    const result = h.core.getObsAnalytics();
    expect(result.functions[0]!.rows).toMatchObject([
      {target:"a:list", calls:3, measured:2, rowsRead:14, rowsWritten:2},
      {target:"b:list", measured:1, rowsRead:7, rowsWritten:1},
    ]);
    expect(JSON.stringify(result)).not.toContain("private-argument");
    h.advance(hour * 168);
    h.core.recordExecLog(entry);
    expect(sql.exec("SELECT ts FROM _live_function_usage")).toHaveLength(0);
  });

  test("limits distinct targets per hour and isolates analytics windows", () => {
    const sql = createSqliteBackend();
    const h = createHarness({ sql });
    for (let i = 0; i < 180; i++) {
      h.core.recordExecLog({kind:"query", target:"task:"+i, durationMs:1, ok:true});
    }
    expect(sql.exec("SELECT ts FROM _live_function_names")).toHaveLength(129);
    h.advance(6 * hour);
    const windows = h.core.getObsAnalytics().functions;
    expect(windows[0]!.rows).toHaveLength(0);
    expect(windows[1]!.rows[0]).toMatchObject({target:"", calls:52});
    expect(windows[1]!.truncated).toBe(true);
    h.advance(162 * hour);
    expect(h.core.getObsAnalytics().functions[2]!.rows).toHaveLength(0);
  });

  test("upgrade backfills only known history once and purges aggregate rows with project deletion", async () => {
    const sql = createSqliteBackend();
    const h = createHarness({ sql });
    const start = h.getNow();
    h.core.recordExecLog({ kind: "action", ok: false, durationMs: 23, target: "task:send" });
    sql.exec("DELETE FROM _live_meta WHERE key = 'function_analytics_since'");
    sql.exec("DROP TABLE _live_function_hours");
    h.advance(hour);
    h.core.initSchema();
    h.core.initSchema();
    const result = h.core.getObsAnalytics();
    expect(result.since).toBe(start);
    expect(result.buckets.at(-2)).toMatchObject({ calls: 1, actions: 1, failures: 1, durationMs: 23 });
    await h.core.purgeAllData();
    expect(sql.exec("SELECT ts FROM _live_function_hours")).toHaveLength(0);
    expect(sql.exec("SELECT ts FROM _live_function_names")).toHaveLength(0);
  });

  test("counts connected identities once, excludes expired tokens and never exports claims", () => {
    const h = createHarness();
    h.connect({ id: "u", claims: { private: "hidden" } });
    h.connect({ id: "u" });
    h.connect({ id: "expired" }, h.getNow() + 10);
    h.connect();
    h.advance(11);
    const result = h.core.getObsAnalytics();
    expect(result).toMatchObject({ activeConnections: 4, connectedUsers: 1, anonymousConnections: 2 });
    expect(result.users).toEqual([{ userId: "u", connections: 2 }]);
  });
});

describe("durable hosted budgets", () => {
  const sandbox = { isAnonymous: true, expiresAt: new Date(1_750_000_000_000 + 3 * 86_400_000).toISOString() };
  function seed(sql: LiveSql, now: number, meter: string, count: number, bytes = 0) {
    sql.exec("INSERT OR REPLACE INTO _live_meta (key,value) VALUES (?,?)", "hosted_daily:" + meter,
      JSON.stringify({ day: Math.floor(now / 86_400_000), count, bytes }));
  }

  test("deployment and failed execution limits precede isolate work and survive restart", async () => {
    const sql = createSqliteBackend();
    let runs = 0;
    let descriptions = 0;
    const functionLoader = {
      get: () => ({
        getEntrypoint: () => ({
          describe: async () => {
            descriptions++;
            return JSON.stringify([["tasks:list", "query", "public"]]);
          },
          run: async () => {
            runs++;
            throw Error("guest failed");
          },
        }),
      }),
    } as unknown as WorkerLoader;
    let h = createHarness({ ...sandbox, sql, functionLoader });
    const request = (route: string, body: unknown) => h.core.handleRpc(new Request("https://test.invalid/__live/fn/" + route, {
      method: "POST", headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" }, body: JSON.stringify(body),
    }));
    const deploy = (version: string) => request("deploy", {
      version, bundle: version, manifest: {
        version, queries: [{ path: "tasks:list", kind: "query", visibility: "public" }], actions: [], mutations: [],
      },
    });
    const run = () => request("query", { call: { path: "tasks:list" }, user: null, server: false });
    seed(sql, h.getNow(), "deploys", 149);
    expect((await deploy("v1")).status).toBe(200);
    expect((await deploy("v2")).status).toBe(429);
    expect(descriptions).toBe(1);
    seed(sql, h.getNow(), "attempts", 4_999);
    expect((await run()).status).toBe(400);
    h = createHarness({ ...sandbox, sql, functionLoader });
    expect((await run()).status).toBe(429);
    expect(runs).toBe(1);
    h.advance(86_400_000);
    expect((await run()).status).toBe(400);
    expect(runs).toBe(2);
  });

  test("storage streaming and buffered reads share a daily byte cap", async () => {
    const sql = createSqliteBackend();
    const h = createHarness({ ...sandbox, sql });
    const { storageId } = await h.core.storageHandleSignedUpload({
      bytes: new Uint8Array([1, 2]), isSecretAuthed: true, access: "public",
    });
    seed(sql, h.getNow(), "downloads", 0, 512 * 1024 ** 2 - 2);
    const args = { storageId, isSecretAuthed: false };
    expect((await h.core.storageGetFileStream(args)).metadata.sizeBytes).toBe(2);
    await expect(h.core.storageGetFile(args)).rejects.toThrow(/daily storage download/i);
    h.advance(86_400_000);
    expect((await h.core.storageGetFile(args)).metadata.sizeBytes).toBe(2);
  });
});

test("hosted schedules commit with writes and receipts, survive restart and a lost ACK, and abort on quota", async () => {
  const sql = createSqliteBackend();
  let deliveries = 0;
  const functionLoader = {
    get: () => ({
      getEntrypoint: () => ({
        describe: async () =>
          JSON.stringify([
            ["app:add", "mutation", "public"],
            ["app:send", "action", "internal"],
          ]),
        run: async (
          input: { kind: string },
          db: (s: string) => string,
          service: (s: string) => Promise<string>,
        ) => {
          if (input.kind === "action") {
            deliveries++;
            return '{"value":true}';
          }
          db(JSON.stringify({ op: "insert", table: "tasks", value: { title: "once" } }));
          const job = await service(JSON.stringify({ op: "schedule", name: "app:send", runAt: 1, args: {} }));
          return JSON.stringify({ value: JSON.parse(job).id });
        },
      }),
    }),
  } as unknown as WorkerLoader;
  let h = createHarness({ sql, functionLoader });
  const call = (route: string, body: unknown) =>
    h.core.handleRpc(
      new Request("https://test.invalid/__live/fn/" + route, {
        method: "POST",
        headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
        body: JSON.stringify(body),
      }),
    );
  const deploy = await call("deploy", {
    version: "v",
    bundle: "bundle",
    manifest: {
      queries: [],
      mutations: [{ kind: "mutation", visibility: "public", path: "app:add" }],
      actions: [{ kind: "action", visibility: "internal", path: "app:send" }],
    },
    schema: {
      snapshot: {
        version: 1,
        tables: [
          {
            name: "tasks",
            indexes: [],
            columns: [{ name: "title", sqlType: "TEXT", optional: false, nullable: false }],
          },
        ],
      },
    },
  });
  expect(deploy.status).toBe(200);
  const write = () =>
    call("mutation", { call: { path: "app:add", idempotencyKey: "edit-1" }, user: { id: "alice" } });
  const quota = h.core.getLimits().maxPendingJobs;
  h.core.getLimits().maxPendingJobs = 0;
  expect((await write()).status).toBe(429);
  expect(sql.exec("SELECT * FROM tasks")).toEqual([]);
  expect(h.core.listJobs()).toEqual([]);
  h.core.getLimits().maxPendingJobs = quota;
  await write(); // Drop the response before the device can acknowledge it.
  expect(h.getAlarmAt()).toBe(h.getNow());
  h = createHarness({ sql, functionLoader });
  const replay = await (await write()).json<{ value: string; deduplicated: boolean }>();
  expect(replay.deduplicated).toBe(true);
  expect(h.core.listJobs().map((j) => j.id)).toEqual([replay.value]);
  expect(sql.exec("SELECT title FROM tasks")).toEqual([{ title: "once" }]);
  await h.core.runAlarm();
  expect(deliveries).toBe(1);
  expect(h.core.getJob(replay.value)?.status).toBe("completed");
  h.advance(86400001);
  expect((await write()).status).toBe(200);
  expect(sql.exec("SELECT title FROM tasks")).toHaveLength(2);
});

test("console explains validated reads and retries only failed jobs", async () => {
  const h = createHarness();
  h.core.applySchema({ version: 1, tables: [{ name: "tasks", indexes: [], columns: [] }] });
  const plan = await h.core.runObsAction({
    mode: "sql_plan",
    sql: "SELECT * FROM tasks WHERE _id=?",
    params: ["42"],
  });
  expect(JSON.stringify(plan.result)).toContain("SEARCH");
  await expect(h.core.runObsAction({ mode: "sql_plan", sql: "DELETE FROM tasks" })).rejects.toThrow();
  await expect(
    h.core.runObsAction({ mode: "sql_plan", sql: "SELECT * FROM _live_fn_code" }),
  ).rejects.toThrow();
  const { id } = await h.core.scheduleJob({ name: "fail", maxAttempts: 1 });
  await h.core.runAlarm();
  const retry = () =>
    h.core.handleRpc(
      new Request("https://test.invalid/__live/jobs/retry", {
        method: "POST",
        headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
        body: JSON.stringify({ id }),
      }),
    );
  expect((await retry()).status).toBe(200);
  expect((await retry()).status).toBe(409);
  expect(h.core.getJob(id)?.status).toBe("scheduled");
});

test("nightly cleanup fires at the UTC boundary and the next deployment removes it", async () => {
  const calls: string[] = [];
  const functionLoader = {
    get: () => ({
      getEntrypoint: () => ({
        describe: async () => JSON.stringify([["tasks:cleanup", "mutation", "internal"]]),
        run: async (input: { path: string }) => {
          calls.push(input.path);
          return '{"value":null}';
        },
      }),
    }),
  } as unknown as WorkerLoader;
  const nowStart = Date.UTC(2026, 11, 15, 2, 59, 59);
  const h = createHarness({ functionLoader, nowStart });
  const deploy = (version: string, crons: unknown[], bindings?: unknown) =>
    h.core.handleRpc(
      new Request("https://test.invalid/__live/fn/deploy", {
        method: "POST",
        headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
        body: JSON.stringify({
          version,
          bundle: "code",
          manifest: {
            queries: [],
            actions: [],
            crons,
            bindings,
            mutations: [{ kind: "mutation", visibility: "internal", path: "tasks:cleanup" }],
          },
        }),
      }),
    );
  const schedule = {
    name: "nightly",
    functionPath: "tasks:cleanup",
    args: {},
    schedule: { type: "cron", expression: "0 3 * * *" },
  };
  expect((await deploy("1", [schedule])).status).toBe(200);
  expect((await deploy("bad", [], { storage: "r2" })).ok).toBe(false);
  expect((await deploy("bad", [], { auth: "guest" })).ok).toBe(false);
  expect(h.core.getManifest().version).toBe("1");
  expect(h.getAlarmAt()).toBe(nowStart + 1000);
  await h.core.runAlarm();
  expect(calls).toEqual([]);
  h.advance(1000);
  await h.core.runAlarm();
  expect(calls).toEqual(["tasks:cleanup"]);
  expect(h.getAlarmAt()).toBe(h.getNow() + 24 * 60 * 60 * 1000);
  expect((await deploy("2", [])).status).toBe(200);
  expect(h.core.listJobs()).toEqual([]);
  h.core.setRuntimeContext({ ...h.core.getRuntimeContext(), isAnonymous: true });
  expect((await deploy("3", [schedule])).ok).toBe(false);
  expect(h.core.listJobs()).toEqual([]);
});

test("preview intents stay isolated from owner handlers across claim", async () => {
  const h = createHarness({ isAnonymous: true });
  await expect(h.core.queueSend({ queue: "fn.worker", body: {} })).rejects.toThrow(/access level/);
  await expect(h.core.workflowCreate({ name: "fn.process" })).rejects.toThrow(/access level/);
  await expect(h.core.scheduleJob({ id: "hosted-job:1", name: "work" })).rejects.toThrow(/Reserved/);
  h.core.setManifest({workflows:[{name:"process",path:"app:process"}]}, "v1");
  const { id } = await h.core.workflowCreate({ name: "preview-fn.process" });
  h.core.setRuntimeContext({ ...h.core.getRuntimeContext(), isAnonymous: false });
  await h.core.runAlarm();
  expect(h.core.workflowGet(id)?.error).toContain("access level");
});

test("a write between snapshot reads retries the entire group before returning a revision", async () => {
  let attempts = 0;
  const tables = ["balance", "history", "summary"];
  const functionLoader = {
    get: () => ({
      getEntrypoint: () => ({
        describe: async () => "[]",
        run: async (_input: unknown, db: (s: string) => string) => {
          const count = (table: string) => JSON.parse(db(JSON.stringify({ op: "count", table })));
          const balance = count("balance");
          if (++attempts === 1) {
            h.core.dbMutate(tables.map(table => ({
              sql: 'INSERT INTO "' + table + '" ("_id", "_creationTime") VALUES (?,?)',
              params: ["same-edit", 1],
            })));
          }
          return JSON.stringify({ value: [balance, count("history"), count("summary")] });
        },
      }),
    }),
  } as unknown as WorkerLoader;
  const h = createHarness({ functionLoader });
  const call = (route: string, body: unknown) => h.core.handleRpc(
    new Request("https://test.invalid/__live/fn/" + route, {
      method: "POST", headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" }, body: JSON.stringify(body),
    }),
  );
  expect((await call("deploy", {
    version: "v", bundle: "code", manifest: { queries: [], mutations: [], actions: [] },
    schema: { snapshot: { version: 1, tables: tables.map(name => ({ name, indexes: [], columns: [] })) } },
  })).status).toBe(200);
  const result = await call("query", { call: { path: "@snapshot" }, user: null });
  expect(await result.json()).toMatchObject({ value: [1, 1, 1], tables });
  expect(attempts).toBe(2);
});

function deliveryFixture(options: { incompleteStep?: boolean } = {}) {
  const sql = createSqliteBackend();
  let rejectMail = false;
  let rejectJob = false;
  const functionLoader = {
    get: () => ({
      getEntrypoint: () => ({
        describe: async () =>
          JSON.stringify([
            ["app:start", "mutation", "public"],
            ["app:work", "mutation", "internal"],
            ["app:finish", "action", "internal"],
            ["app:mail", "queue", "internal"],
            ["app:process", "workflow", "internal"],
          ]),
        run: async (
          { path }: { path: string },
          db: (s: string) => string,
          service: (s: string) => Promise<string>,
        ) => {
          if (path === "app:process" && options.incompleteStep)
            await service(JSON.stringify({ op: "checkpoint", name: "charge", kind: "do" }));
          if (path === "app:work" && rejectJob) throw new Error("worker unavailable");
          if (path === "app:mail" && rejectMail) throw new Error("unavailable");
          if (path === "app:start") {
            await service(JSON.stringify({ op: "schedule", name: "app:work", runAt: 1, args: {} }));
            await service(JSON.stringify({ op: "enqueue", name: "mail", body: {} }));
            await service(JSON.stringify({ op: "start", name: "process", options: { id: "flow" } }));
          } else if (path !== "app:finish") {
            db(JSON.stringify({ op: "insert", table: "effects", value: { label: path } }));
            await service(JSON.stringify({ op: "schedule", name: "app:finish", runAt: 1, args: {} }));
          }
          return JSON.stringify({ value: path === "app:process" ? { output: "complete" } : true });
        },
      }),
    }),
  } as unknown as WorkerLoader;
  const h = createHarness({ sql, functionLoader });
  const call = (op: string, body?: unknown) =>
    h.core.handleRpc(
      new Request("https://test.invalid/__live/fn/" + op, {
        method: body ? "POST" : "GET",
        headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
        body: JSON.stringify(body),
      }),
    );
  const deploy = (version: string, queue = {}) =>
    call("deploy", {
      version,
      bundle: version,
      manifest: {
        queries: [],
        mutations: [
          { path: "app:start", visibility: "public", kind: "mutation" },
          { path: "app:work", visibility: "internal", kind: "mutation" },
        ],
        actions: [{ path: "app:finish", visibility: "internal", kind: "action" }],
        queues: [{ name: "mail", path: "app:mail", ...queue }],
        workflows: [{ name: "process", path: "app:process" }],
      },
      schema: {
        snapshot: {
          version: 1,
          tables: [
            {
              name: "effects",
              indexes: [],
              columns: [{ name: "label", sqlType: "TEXT", optional: false, nullable: false }],
            },
          ],
        },
      },
    });
  const start = () =>
    call("mutation", { call: { path: "app:start", idempotencyKey: "one-operation" }, user: { id: "test" } });
  return {
    ...h,
    sql,
    functionLoader,
    call,
    deploy,
    start,
    failJob: (value: boolean) => { rejectJob = value; },
    failMail: (value: boolean) => {
      rejectMail = value;
    },
  };
}

test("post-commit alarm failures repair on replay and delivery acknowledgements commit with writes", async () => {
  const h = deliveryFixture();
  expect((await h.deploy("v1")).ok).toBe(true);
  const sync = h.core.syncAlarm.bind(h.core);
  let failures = 2;
  h.core.syncAlarm = async () => {
    if (failures-- > 0) throw new Error("interrupted registration");
    return sync();
  };
  expect((await h.start()).ok).toBe(true);
  expect(h.getAlarmAt()).toBeNull();
  const reopened = createHarness({ sql: h.sql, functionLoader: h.functionLoader });
  await reopened.core.syncAlarm(h.getNow() + 60_000);
  expect(reopened.getAlarmAt()).toBe(h.getNow());
  expect(await (await h.start()).json()).toMatchObject({ deduplicated: true });
  expect(h.getAlarmAt()).toBe(h.getNow());
  // At each SQLite commit, a new effect must already have consumed its delivery.
  const transaction = h.sql.transactionSync!;
  const observed = new Set<string>();
  h.sql.transactionSync = (fn) =>
    transaction(() => {
      const result = fn();
      for (const { label } of h.sql.exec<{ label: string }>("SELECT label FROM effects")) {
        if (observed.has(label)) continue;
        if (label === "app:work")
          expect(h.core.listJobs().find((j) => j.name === label)?.status).toBe("completed");
        if (label === "app:mail") expect(h.core.queueStats("fn.mail").processing).toBe(0);
        if (label === "app:process") expect(h.core.workflowGet("flow")?.status).toBe("complete");
        observed.add(label);
      }
      return result;
    });
  failures = 1;
  await h.core.runAlarm();
  expect(observed).toEqual(new Set(["app:work", "app:mail", "app:process"]));
  const cold = createHarness({ sql: h.sql, functionLoader: h.functionLoader });
  cold.advance(300_000);
  await cold.core.runAlarm();
  expect(h.sql.exec("SELECT label FROM effects")).toHaveLength(3);
  expect(
    cold.core.listJobs().filter((j) => j.name === "app:finish" && j.status === "completed"),
  ).toHaveLength(3);
});

test("release inspection, execution fences and rollback use the stored version for old manifests", async () => {
  const h = deliveryFixture();
  expect((await h.deploy("v1")).ok).toBe(true);
  // Simulate already-persisted deployments whose manifest omitted the optional version.
  h.sql.exec("UPDATE _live_app_manifest SET manifest_json=json_remove(manifest_json,'$.version')");
  expect((await h.deploy("v2")).ok).toBe(true);
  h.sql.exec("UPDATE _live_app_manifest SET manifest_json=json_remove(manifest_json,'$.version')");
  const release = await (await h.call("release")).json<{ release: string; version: string }>();
  expect(release.version).toBe("v2");
  expect((await h.call("mutation", { call: { path: "app:start", expectedVersion: "v1" } })).status).toBe(409);
  expect(await (await h.call("rollback", { expectedRelease: release.release })).json()).toMatchObject({
    version: "v1",
  });
  expect((await h.call("rollback", { expectedRelease: release.release })).status).toBe(409);
});

test("legacy queues, workflows and cron-like IDs keep their original dispatch across upgrade", async () => {
  const sql = createSqliteBackend();
  const calls: string[] = [];
  const config = {
    sql,
    queueHandlers: new Map<string, LocalQueueDefinition>([
      [
        "fn.mail",
        {
          handler: (batch) => {
            calls.push("queue");
            batch.ackAll();
          },
        },
      ],
    ]),
    workflowHandlers: new Map<string, WorkflowHandler>([
      [
        "fn.process",
        async () => {
          calls.push("flow");
        },
      ],
    ]),
    jobHandlers: new Map<string, LocalJobHandler>([
      [
        "legacy",
        () => {
          calls.push("job");
        },
      ],
    ]),
  };
  const first = createHarness(config);
  await first.core.queueSend({ queue: "fn.mail", body: {} });
  await first.core.workflowCreate({ name: "fn.process" });
  await first.core.scheduleJob({ id: "ordinary", name: "legacy" });
  sql.exec("UPDATE _live_jobs SET id='hosted-cron:legacy'");
  for (const table of ["_live_jobs", "live_workflow_instances", "live_queue_messages", "live_queue_dlq"])
    sql.exec(`ALTER TABLE ${table} DROP COLUMN hosted`);
  const cold = createHarness(config);
  cold.core.setManifest({}, "v1");
  await cold.core.runAlarm();
  expect(calls.sort()).toEqual(["flow", "job", "queue"]);
  expect(cold.core.queueStats("fn.mail").deadLettered).toBe(0);
});

test("hosted queue policy survives retry, named dead letters and replay", async () => {
  const h = deliveryFixture();
  expect((await h.deploy("bad", { maxBatchSize: 5 })).ok).toBe(false);
  expect(
    (await h.deploy("v1", { maxRetries: 3, backoff: "constant", deadLetterQueue: "mail-errors" })).ok,
  ).toBe(true);
  h.failMail(true);
  await h.start();
  for (let i = 0; i < 3; i++) {
    await h.core.runAlarm();
    h.advance(5000);
  }
  expect(h.core.queueStats("mail-errors").deadLettered).toBe(1);
  expect(h.core.queueStats("fn.mail").deadLettered).toBe(0);
  const [letter] = h.core.queueListDeadLetters("mail-errors");
  expect(letter?.attempts).toBe(3);
  h.failMail(false);
  expect(await h.core.queueReplayDeadLetter("mail-errors", letter!.id)).toBe(true);
  expect(h.core.queueStats("fn.mail").pending).toBe(1);
  await h.core.runAlarm();
  expect(h.sql.exec("SELECT label FROM effects WHERE label='app:mail'")).toHaveLength(1);
});

test("manual retry preserves hosted dispatch, checks access and consumes the failed delivery once", async () => {
  const h = deliveryFixture();
  expect((await h.deploy("v1")).ok).toBe(true);
  h.failJob(true);
  expect((await h.start()).ok).toBe(true);
  for (let i = 0; i < 3; ++i) {
    await h.core.runAlarm();
    h.advance(20_000);
  }
  const job = h.core.listJobs().find(j => j.name === "app:work")!;
  expect(job.status).toBe("failed");
  const retry = () => h.core.handleRpc(new Request("https://test.invalid/__live/jobs/retry", {
    method: "POST",
    headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
    body: JSON.stringify({ id: job.id, hosted: null, name: "wrong" }),
  }));
  h.failJob(false);
  const owner = h.core.getRuntimeContext();
  h.core.setRuntimeContext({ ...owner, isAnonymous: true });
  expect((await retry()).status).toBe(403);
  h.core.setRuntimeContext(owner);
  expect((await retry()).status).toBe(200);
  expect((await retry()).status).toBe(409);
  expect(h.core.getJob(job.id)).toMatchObject({ name: "app:work", status: "scheduled", attempts: 0 });
  expect(h.getAlarmAt()).toBe(h.getNow());
  await h.core.runAlarm();
  expect(h.core.getJob(job.id)?.status).toBe("completed");
  expect(h.sql.exec("SELECT * FROM effects WHERE label='app:work'")).toHaveLength(1);
});

test("a project webhook can still receive a legacy preview-fn queue after upgrade", async () => {
  const received: string[] = [];
  const h = createHarness({
    webhookUrl: "https://hooks.acme.io/queues",
    fetchImpl: (async (_url, init) => {
      received.push(JSON.parse(String(init?.body)).queue);
      return Response.json({ ackAll: true });
    }) as typeof fetch,
  });
  await h.core.queueSend({ queue: "preview-fn.legacy", body: {} });
  await h.core.runAlarm();
  expect(received).toEqual(["preview-fn.legacy"]);
});

test("an older bundle cannot commit an unfinished step by returning a fallback", async () => {
  const h = deliveryFixture({ incompleteStep: true });
  expect((await h.deploy("old")).ok).toBe(true);
  await h.core.workflowCreate({ name: "fn.process", id: "flow" });
  await h.core.runAlarm();
  expect(h.core.workflowGet("flow")?.error).toContain("Rebuild the workflow bundle");
  expect(h.sql.exec("SELECT * FROM effects")).toHaveLength(0);
  expect(h.core.listJobs()).toHaveLength(0);
});

test("interleaved event rings survive rollback, eviction, and retention changes", () => {
  const sql = createSqliteBackend();
  const hub = (limit: number) => createHarness({ sql, limits: { maxRingEventsPerTopic: limit } }).core;
  const core = hub(3);
  const send = (topic: string, n: number) => core.publish(topic, "tick", n);
  send("a", 1);
  send("b", 10);
  expect(() => sql.transactionSync!(() => {
    send("a", 99);
    throw new Error("rollback");
  })).toThrow("rollback");
  send("a", 2);
  send("b", 11);
  send("a", 3);
  const retained = (topic: string) => sql.exec("SELECT payload FROM _live_events WHERE topic=? ORDER BY seq", topic)
    .map(r => Number(r.payload));
  expect(retained("a")).toEqual([1, 2, 3]);
  send("a", 4);
  expect(retained("a")).toEqual([2, 3, 4]);
  hub(2).publish("a", "tick", 5);
  expect(retained("a")).toEqual([4, 5]);
  expect(retained("b")).toEqual([10, 11]);
});

test("cached reads run each handler and preserve the cursor at the point of the read", async () => {
  const sql = createSqliteBackend();
  const bounded = sql.execBounded!;
  let reads = 0, executions = 0;
  sql.execBounded = (limit, query, ...args) => {
    if (query.startsWith("SELECT COUNT")) reads++;
    return bounded(limit, query, ...args);
  };
  const functionLoader = {
    get: () => ({
      getEntrypoint: () => ({
        describe: async () => "[]",
        run: async ({ args }: { args: { allowed: boolean } }, db: (s: string) => string) => {
          executions++;
          const count = JSON.parse(db(JSON.stringify({ op: "count", table: "items" })));
          if (!args.allowed) throw new Error("denied");
          if (executions === 3) {
            h.core.dbMutate([{ sql: 'INSERT INTO "items" ("_id","_creationTime") VALUES (?,?)', params: ["a", 1] }]);
          }
          return JSON.stringify({ value: count });
        },
      }),
    }),
  } as unknown as WorkerLoader;
  const h = createHarness({ functionLoader, sql });
  const call = (route: string, body: unknown) => h.core.handleRpc(
    new Request("https://test.invalid/__live/fn/" + route, {
      method: "POST", headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" }, body: JSON.stringify(body),
    }),
  );
  expect((await call("deploy", {
    version: "v", bundle: "code", manifest: { queries: [], mutations: [], actions: [] },
    schema: { snapshot: { version: 1, tables: [{ name: "items", indexes: [], columns: [] }] } },
  })).status).toBe(200);
  const query = (allowed = true) => call("query", { call: { path: "@snapshot", args: { allowed } }, user: null });
  const first = await (await query()).json();
  expect(first).toMatchObject({ value: 0, tables: ["items"] });
  expect((await query(false)).status).toBe(400);
  expect(await (await query()).json()).toMatchObject({ value: 0, tableSeq: (first as { tableSeq: object }).tableSeq });
  expect(reads).toBe(1);
  const next = await (await query()).json<{value: number; tableSeq: {items: number}}>();
  expect(next.value).toBe(1);
  expect(next.tableSeq.items).toBeGreaterThan(0);
  expect(reads).toBe(2);
  expect(executions).toBe(4);
});

test("queued and active readers cannot return results across a deployment change", async () => {
  let runs = 0;
  let release!: () => void;
  const barrier = new Promise<void>(resolve => { release = resolve; });
  const functionLoader = {
    get: () => ({
      getEntrypoint: () => ({
        describe: async () => "[]",
        run: async () => {
          runs++;
          await barrier;
          return JSON.stringify({ value: true });
        },
      }),
    }),
  } as unknown as WorkerLoader;
  const h = createHarness({ functionLoader });
  const call = (route: string, body: unknown) => h.core.handleRpc(
    new Request("https://test.invalid/__live/fn/" + route, {
      method: "POST", headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" }, body: JSON.stringify(body),
    }),
  );
  const deploy = (version: string) => call("deploy", {
    version, bundle: "code", manifest: { queries: [], mutations: [], actions: [] },
    schema: { snapshot: { version: 1, tables: [{ name: "items", indexes: [], columns: [] }] } },
  });
  const query = () => call("query", { call: { path: "@snapshot" }, user: null });
  expect((await deploy("1")).status).toBe(200);
  const readers = Array.from({ length: 17 }, query);
  await Bun.sleep(0);
  expect(runs).toBe(16);
  try {
    expect((await deploy("2")).status).toBe(200);
  } finally {
    release();
  }
  for (const result of await Promise.all(readers)) expect(result.status).toBe(409);
  expect(runs).toBe(16);
  expect((await query()).status).toBe(200);
});

describe("Track 2 Hardening: WS frame decoding, WITHOUT ROWID snapshots, internal topic auth, multiline metering, and ReadCheckpoint", () => {
  test("WS frame decode checks size before encoding, parses once, and blocks control-frame rate-limit & write-admission bypasses", async () => {
    const h = createHarness({ limits: { maxPayloadBytes: 256 } });
    const ws = h.connect({ id: "u1" });
    ws.clear();

    // 1. O(1) oversized text check & exact UTF-8 multibyte check & binary ArrayBuffer check
    const hugeAscii = "a".repeat(257);
    expect(decodeWsFrame(hugeAscii, 256)).toEqual({
      ok: false,
      code: "payload_too_large",
      byteLength: 257,
      maxBytes: 256,
    });
    // 100 emoji = 200 UTF-16 code units (<= 256) but 400 UTF-8 bytes (> 256)
    const multibyte = "🚀".repeat(100);
    expect(multibyte.length).toBe(200);
    expect(decodeWsFrame(multibyte, 256)).toEqual({
      ok: false,
      code: "payload_too_large",
      byteLength: 400,
      maxBytes: 256,
    });
    const oversizedBin = new Uint8Array(257).buffer;
    expect(decodeWsFrame(oversizedBin, 256)).toEqual({
      ok: false,
      code: "payload_too_large",
      byteLength: 257,
      maxBytes: 256,
    });

    // 2. Write admission classifies binary ArrayBuffer and Unicode-escaped JSON identically to plain text
    const encoder = new TextEncoder();
    const binMutation = encoder.encode(
      JSON.stringify({ type: "rpc_req", id: "b1", kind: "mutation", path: "items.create", args: {} }),
    );
    expect(isWriteWsFrame(decodeWsFrame(binMutation, 4096))).toBe(true);

    const binAction = encoder.encode(
      JSON.stringify({ type: "rpc_req", id: "b2", kind: "action", path: "items.sync", args: {} }),
    );
    expect(isWriteWsFrame(decodeWsFrame(binAction, 4096))).toBe(true);

    const binQuery = encoder.encode(
      JSON.stringify({ type: "rpc_req", id: "b3", kind: "query", path: "items.list", args: {} }),
    );
    expect(isWriteWsFrame(decodeWsFrame(binQuery, 4096))).toBe(false);

    const unicodeEscapedMutation = '{"type":"\\u0072pc_req","id":"u1","kind":"\\u006dutation","path":"items.create"}';
    expect(isWriteWsFrame(decodeWsFrame(unicodeEscapedMutation, 4096))).toBe(true);

    const reorderedMutation = '{"kind":"mutation","path":"items.create","id":"r1","type":"rpc_req"}';
    expect(isWriteWsFrame(decodeWsFrame(reorderedMutation, 4096))).toBe(true);

    // 3. Crafted duplicate-key frame disguised with {"type":"rpc_req" prefix MUST hit the strict 60/10s control-frame limit!
    const disguisedSubscribe = '{"type":"rpc_req","type":"subscribe","topic":"room:bypass"}';
    for (let i = 0; i < 65; i++) {
      await h.core.onMessage(ws, disguisedSubscribe);
    }
    expect(ws.messages().some((m) => m.type === "error" && m.code === "limit_exceeded")).toBe(true);
    for (let i = 0; i < 125; i++) {
      await h.core.onMessage(ws, disguisedSubscribe);
    }
    expect(ws.closed).toBe(true);
    expect(ws.closeCode).toBe(1008);
  });

  test("snapshots export and restore multi-page clustered WITHOUT ROWID tables without data loss", () => {
    const sql = createSqliteBackend();
    const h = createHarness({ sql, limits: { maxStorageBytes: 64 * 1024 * 1024, maxPayloadBytes: 1024 * 1024 } });
    h.core.applySchema({
      version: 1,
      tables: [
        {
          name: "room_messages",
          clustered: { fields: ["room", "seq"], idIndex: true },
          columns: [
            { name: "room", sqlType: "TEXT", optional: false, nullable: false },
            { name: "seq", sqlType: "INTEGER", optional: false, nullable: false },
            { name: "body", sqlType: "TEXT", optional: false, nullable: false },
          ],
          indexes: [],
        },
        {
          name: "notes",
          columns: [{ name: "title", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [],
        },
      ],
    });

    // Insert 300 rows (> SNAPSHOT_PAGE_ROWS=250) into the clustered WITHOUT ROWID table
    for (let i = 1; i <= 300; i++) {
      const room = i <= 150 ? "alpha" : "beta";
      sql.exec(
        `INSERT INTO "room_messages" ("_id", "_creationTime", "room", "seq", "body") VALUES (?, ?, ?, ?, ?)`,
        `msg_${i}`,
        1_750_000_000_000 + i,
        room,
        i,
        `body-${i}`,
      );
    }
    sql.exec(
      `INSERT INTO "notes" ("_id", "_creationTime", "title") VALUES ('n1', 1750000000001, 'hello')`,
    );

    const snap = h.core.createSnapshot("clustered-full");
    expect(snap.tableCount).toBe(2);
    expect(snap.rowCount).toBe(301);

    // Wipe both tables completely
    sql.exec(`DELETE FROM "room_messages"`);
    sql.exec(`DELETE FROM "notes"`);
    expect(sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM "room_messages"`)[0]!.c).toBe(0);

    // Restore snapshot -> all 300 clustered rows + 1 standard row survive intact
    const restored = h.core.restoreSnapshot(snap.id);
    expect(restored.restoredRows).toBe(301);
    const countRow = sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM "room_messages"`)[0]!;
    expect(countRow.c).toBe(300);
    const first = sql.exec<{ _id: string; room: string; seq: number; body: string }>(
      `SELECT _id, room, seq, body FROM "room_messages" WHERE room = 'alpha' AND seq = 1`,
    )[0];
    const last = sql.exec<{ _id: string; room: string; seq: number; body: string }>(
      `SELECT _id, room, seq, body FROM "room_messages" WHERE room = 'beta' AND seq = 300`,
    )[0];
    expect(first).toEqual({ _id: "msg_1", room: "alpha", seq: 1, body: "body-1" });
    expect(last).toEqual({ _id: "msg_300", room: "beta", seq: 300, body: "body-300" });
    expect(sql.exec<{ title: string }>(`SELECT title FROM "notes"`)[0]?.title).toBe("hello");
  });

  test("mixed-auth projects block unauthenticated WS clients from __fn:dirty:*, __fn:reload, and __internal:*", async () => {
    for (const authMode of ["hs256", "jwks", "mixed"] as const) {
      const h = createHarness({ authMode, allowAnonymous: true });
      const anon = h.connect(null);
      const authed = h.connect({ id: "u_ok" }, h.getNow() + 60_000);
      for (const internalTopic of [
        "__fn:dirty:messages",
        "__fn:table:messages",
        "__fn:sub:sub_123",
        "__fn:reload",
        "__internal:admin",
      ]) {
        expect(defaultTopicAllowed(internalTopic, null, authMode, true)).toBe(false);
        expect(defaultTopicAllowed(internalTopic, { id: "u_ok" }, authMode, true)).toBe(true);
        anon.clear();
        await h.core.onMessage(anon, JSON.stringify({ type: "subscribe", topic: internalTopic }));
        expect(anon.messages().at(-1)).toMatchObject({ type: "error", code: "forbidden", topic: internalTopic });

        authed.clear();
        await h.core.onMessage(authed, JSON.stringify({ type: "subscribe", topic: internalTopic }));
        expect(authed.messages().at(-1)).toMatchObject({ type: "subscribed", topic: internalTopic });
      }
    }
    // Open mode still allows unauthenticated subscriptions to __fn:*
    expect(defaultTopicAllowed("__fn:dirty:messages", null, "open", true)).toBe(true);
    expect(defaultTopicAllowed("__fn:reload", null, "open", true)).toBe(true);
  });

  test("raw-SQL invalidation events broadcast fresh post-insert sequence numbers (never stale 0)", async () => {
    const sql = createSqliteBackend();
    const h = createHarness({ sql, authMode: "open" });
    h.core.applySchema({
      version: 1,
      tables: [
        {
          name: "items",
          columns: [{ name: "title", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [],
        },
      ],
    });
    sql.exec(`INSERT INTO _live_fn_code VALUES (1, 'rel_1', 'code', '{}')`);
    const ws = h.connect(null);
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "__fn:dirty:items" }));
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "__fn:table:items" }));
    ws.clear();

    // First raw SQL insert -> event seq MUST be >= 1 (not stale 0)
    h.core.dbMutate([
      {
        sql: `INSERT INTO "items" ("_id", "_creationTime", "title") VALUES (?, ?, ?)`,
        params: ["i1", 1000, "first"],
      },
    ]);
    const ev1 = ws.messages().filter((m) => m.type === "event") as Array<{ topic: string; seq: number }>;
    expect(ev1.length).toBe(2);
    for (const e of ev1) {
      expect(e.seq).toBeGreaterThanOrEqual(1);
    }
    const prevDirtySeq = ev1.find((e) => e.topic === "__fn:dirty:items")!.seq;
    ws.clear();

    // Second raw SQL insert -> event seq MUST strictly increase
    h.core.dbMutate([
      {
        sql: `INSERT INTO "items" ("_id", "_creationTime", "title") VALUES (?, ?, ?)`,
        params: ["i2", 1001, "second"],
      },
    ]);
    const ev2 = ws.messages().filter((m) => m.type === "event") as Array<{ topic: string; seq: number }>;
    const nextDirtySeq = ev2.find((e) => e.topic === "__fn:dirty:items")!.seq;
    expect(nextDirtySeq).toBeGreaterThan(prevDirtySeq);
  });

  test("only trusted backend release operations qualify for free deployment", () => {
    const post = new Request("https://test.invalid", {
      method: "POST", headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
    });
    for (const kind of ["deploy", "rollback", "sync-deployment"]) {
      const path = "/__live/fn/" + kind;
      expect(isBackendRelease(post, path)).toBe(true);
      expect(isBackendRelease(new Request(post.url, { method: "POST" }), path)).toBe(false);
      expect(isBackendRelease(new Request(post.url, { headers: post.headers }), path)).toBe(false);
    }
    for (const kind of ["query", "mutation", "action", "deploy/extra"])
      expect(isBackendRelease(post, "/__live/fn/" + kind)).toBe(false);
  });

  test("isInternalBookkeepingSql excludes multiline internal execution-log queries without matching customer queries", () => {
    // Multiline SELECT from _live_exec_logs (GET /__live/fn/logs and getObsLogs)
    expect(
      isInternalBookkeepingSql(`SELECT id, ts, kind, target AS path, duration_ms AS durationMs, detail_json,
          CASE WHEN ok THEN 'success' ELSE 'error' END AS status
        FROM _live_exec_logs WHERE kind IN ('query','mutation') ORDER BY id DESC LIMIT 500`),
    ).toBe(true);
    expect(
      isInternalBookkeepingSql(`SELECT id, ts, kind, target, duration_ms, ok, status, detail_json, user_id, impersonated
       FROM _live_exec_logs
       WHERE kind = ?
       ORDER BY ts DESC, id DESC
       LIMIT ?`),
    ).toBe(true);
    expect(
      isInternalBookkeepingSql(`INSERT INTO _live_exec_logs
          (ts, kind, target, duration_ms, ok, status, detail_json, user_id, impersonated)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`),
    ).toBe(true);
    expect(
      isInternalBookkeepingSql(`INSERT OR REPLACE INTO _live_function_hours
        SELECT ts FROM _live_exec_logs`),
    ).toBe(true);
    expect(isInternalBookkeepingSql(`DELETE FROM _live_exec_logs WHERE id <= 10`)).toBe(true);
    expect(isInternalBookkeepingSql(`INSERT INTO _live_table_versions (table_name, seq, commit_seq, updated_at)
      VALUES (?, ?, ?, ?) ON CONFLICT(table_name) DO UPDATE SET seq = excluded.seq`)).toBe(true);
    expect(isInternalBookkeepingSql(`SELECT table_name, seq FROM _live_table_versions`)).toBe(true);
    expect(isInternalBookkeepingSql(`INSERT INTO "sessionReceipts" (_id, checkpoint) VALUES (?, ?)`)).toBe(false);
    expect(isInternalBookkeepingSql(`SELECT * FROM messages WHERE body = 'FROM _live_table_versions'`)).toBe(false);
    expect(isInternalBookkeepingSql(`SELECT value\n FROM _live_meta WHERE key = ?`)).toBe(true);

    // Customer queries MUST remain metered (return false)
    expect(isInternalBookkeepingSql(`SELECT * FROM messages WHERE text = 'FROM _live_exec_logs'`)).toBe(false);
    expect(isInternalBookkeepingSql(`SELECT * FROM users JOIN _live_meta ON 1=1`)).toBe(false);
    expect(isInternalBookkeepingSql(`INSERT INTO messages (_id, text) VALUES ('1', 'hi')`)).toBe(false);
  });

  test("ReadCheckpoint stays reachable across repeated settled reads when releases are preserved", async () => {
    const kvMap = new Map<string, unknown>();
    let kvPuts = 0;
    const kv: SyncKvStorage = {
      get: <T>(k: string) => kvMap.get(k) as T | undefined,
      put: (k: string, v: unknown) => {
        kvPuts++;
        kvMap.set(k, v);
      },
      delete: (k: string) => kvMap.delete(k),
      list: <T>(opts?: { prefix?: string }) => {
        const out = new Map<string, T>();
        for (const [k, v] of kvMap) {
          if (!opts?.prefix || k.startsWith(opts.prefix)) out.set(k, v as T);
        }
        return out;
      },
    };
    const cp = new ReadCheckpoint(kv, 16);
    const account = { owner: "acct_cp", tier: "pro" as const, mode: "enforce" as const, revision: 1 };
    const source = "proj_1:global";
    let settledReports = 0;
    let clock = 1_000;
    const batch = new UsageBatch(
      async () => ({ grant: 100_000_000 }),
      async (acct, src, report) => {
        settledReports++;
        cp.ack(acct, src, report);
        if (report.window && report.releases?.length) cp.discard(report.window);
      },
      () => {},
      () => clock,
      (acct, src, report) => cp.save(acct, src, report, 8192),
    );

    const doRead = async () => {
      clock += 10;
      const w = await batch.begin(account, source, { requests: 1, hubRequests: 1 }, 0);
      await batch.finish(w, {
        kind: "report",
        units: { calls: 1, rowsRead: 4 },
        snapshot: { database: 8192 },
        releases: [{ day: 20438, id: "rel_settled" }],
      });
      return w;
    };

    // 1st read (cold) settles and acks the release
    const w1 = await doRead();
    expect(settledReports).toBe(1);
    expect(w1.checkpointed).toBe(false);

    // Next 20 hot reads MUST hit ReadCheckpoint (stay in one open window, amortize KV writes via stride 16!)
    let lastWindow = w1;
    for (let i = 0; i < 20; i++) {
      lastWindow = await doRead();
      expect(lastWindow.checkpointed).toBe(true);
    }
    expect(settledReports).toBe(1);
    // 1st read in window + 17th read in window (stride 16) = 2 KV puts instead of 20
    expect(kvPuts).toBe(2);
    expect(kvMap.size).toBe(1);

    // Flush settles cleanly and discards checkpoint
    await batch.flushOpen();
    expect(settledReports).toBe(2);
    expect(kvMap.size).toBe(0);
  });

  test("UsageBatch keeps write/mixed growth windows open for already-acknowledged releases and flushes new releases", async () => {
    const kvMap = new Map<string, unknown>();
    const kv: SyncKvStorage = {
      get: <T>(k: string) => kvMap.get(k) as T | undefined,
      put: (k: string, v: unknown) => {
        kvMap.set(k, v);
      },
      delete: (k: string) => kvMap.delete(k),
      list: <T>(opts?: { prefix?: string }) => {
        const out = new Map<string, T>();
        for (const [k, v] of kvMap) {
          if (!opts?.prefix || k.startsWith(opts.prefix)) out.set(k, v as T);
        }
        return out;
      },
    };
    const cp = new ReadCheckpoint(kv, 16);
    const account = { owner: "acct_growth_batch", tier: "pro" as const, mode: "enforce" as const, revision: 1 };
    const source = "proj_1:global";
    let admits = 0;
    let settledReports = 0;
    let clock = 1_000;
    const batch = new UsageBatch(
      async () => {
        admits++;
        return { grant: 100_000_000 };
      },
      async (acct, src, report) => {
        settledReports++;
        cp.ack(acct, src, report);
        if (report.window && report.releases?.length) cp.discard(report.window);
      },
      () => {},
      () => clock,
      (acct, src, report) => cp.save(acct, src, report, 8192),
      (acct, src, report) => cp.isAcknowledged(acct, src, report),
    );

    const doOp = async (growth: number, releaseId = "rel_v1", day = 20438) => {
      clock += 10;
      const w = await batch.begin(account, source, { messages: 1 }, growth);
      await batch.finish(w, {
        kind: "report",
        units: { calls: 1, rowsWritten: growth ? 1 : 0 },
        snapshot: { database: 8192 },
        releases: [{ day, id: releaseId }],
      });
      return w;
    };

    // 1st write (cold, unacknowledged release) settles immediately and acks rel_v1
    await doOp(1);
    expect(admits).toBe(1);
    expect(settledReports).toBe(1);

    // Subsequent 20 writes + post-write reads MUST stay in ONE open growth window (no per-call close!)
    for (let i = 0; i < 10; i++) await doOp(1);
    for (let i = 0; i < 10; i++) await doOp(0);
    expect(admits).toBe(2);
    expect(settledReports).toBe(1);
    expect(batch.hasOpen()).toBe(true);

    // A new release or UTC day rollover flushes immediately to record the new release promptly
    await doOp(1, "rel_v2", 20438);
    expect(settledReports).toBe(2);
    await doOp(1, "rel_v2", 20439);
    expect(settledReports).toBe(3);
  });
});

describe("Unmetered tenants, scoped topic claims, and ephemeral/batch publish", () => {
  test("unmetered hubs skip monthly event counters, storage budget caps, and connection caps with zero _live_meta writes", () => {
    const sql = createSqliteBackend();
    const h = createHarness({
      sql,
      unmetered: true,
      limits: {
        monthlyEvents: 1,
        maxConnectionsPerProject: 1,
        maxStorageBytes: 128,
      },
      getDatabaseSize: () => 10_000_000,
    });

    // Connection cap is bypassed
    h.connect({ id: "u1" });
    expect(h.core.canAcceptConnection()).toBe(true);
    h.connect({ id: "u2" });
    expect(h.core.canAcceptConnection()).toBe(true);

    // Monthly events cap & storage budget cap are bypassed with zero monthly_events writes
    for (let i = 0; i < 5; i++) {
      const res = h.core.publish("stream:1", "tick", { i });
      expect(res.seq).toBeGreaterThan(0);
    }
    const metaRows = sql.exec<{ key: string }>(
      `SELECT key FROM _live_meta WHERE key LIKE 'monthly_events:%'`,
    );
    expect(metaRows).toEqual([]);
  });

  test("defaultTopicAllowed enforces scopedTopicPrefixes via JWT claims while preserving backwards compatibility", () => {
    const alice = { id: "u_alice", claims: { topics: ["thread:t1", "private:room-a"], topicPrefixes: ["org:acme:", "build:proj1:", ""] } };
    const bob = { id: "u_bob", claims: {} };
    const scoped = ["org:", "thread:", "build:", "private:"];

    // Without scopedTopicPrefixes: 100% backwards-compatible
    expect(defaultTopicAllowed("org:acme:chat", null, "open", true)).toBe(true);
    expect(defaultTopicAllowed("private:room-a", bob, "hs256", false)).toBe(true);
    expect(defaultTopicAllowed("user:u_bob:inbox", bob, "hs256", false)).toBe(true);
    expect(defaultTopicAllowed("user:u_alice", bob, "hs256", false)).toBe(false);

    // With scopedTopicPrefixes: exact topics & prefix claims required
    expect(defaultTopicAllowed("thread:t1", alice, "hs256", false, scoped)).toBe(true);
    expect(defaultTopicAllowed("thread:t2", alice, "hs256", false, scoped)).toBe(false);
    expect(defaultTopicAllowed("thread:t1:extra", alice, "hs256", false, scoped)).toBe(false);
    expect(defaultTopicAllowed("private:room-a", alice, "hs256", false, scoped)).toBe(true);
    expect(defaultTopicAllowed("private:room-b", alice, "hs256", false, scoped)).toBe(false);
    expect(defaultTopicAllowed("org:acme:events", alice, "hs256", false, scoped)).toBe(true);
    expect(defaultTopicAllowed("org:other:events", alice, "hs256", false, scoped)).toBe(false);
    expect(defaultTopicAllowed("org:acme", alice, "hs256", false, scoped)).toBe(false);
    expect(defaultTopicAllowed("build:proj1:logs", alice, "hs256", false, scoped)).toBe(true);

    // Empty string prefix in claims must never grant wildcard access
    expect(defaultTopicAllowed("build:proj2:logs", alice, "hs256", false, scoped)).toBe(false);

    // Signed-in user without claims is denied on scoped topics, but user:<id> and public topics still work
    expect(defaultTopicAllowed("org:acme:events", bob, "hs256", false, scoped)).toBe(false);
    expect(defaultTopicAllowed("private:room-a", bob, "hs256", false, scoped)).toBe(false);
    expect(defaultTopicAllowed("user:u_bob", bob, "hs256", false, scoped)).toBe(true);
    expect(defaultTopicAllowed("user:u_bob:notifications", bob, "hs256", false, scoped)).toBe(true);
    expect(defaultTopicAllowed("user:u_alice", bob, "hs256", false, scoped)).toBe(false);
    expect(defaultTopicAllowed("status:public", bob, "hs256", false, scoped)).toBe(true);

    // Anonymous denied for scoped prefixes even in open mode
    expect(defaultTopicAllowed("org:acme:events", null, "open", true, scoped)).toBe(false);
    expect(defaultTopicAllowed("status:public", null, "open", true, scoped)).toBe(true);
  });

  test("WS subscribe, presence, and in-band auth refresh enforce scopedTopicPrefixes", async () => {
    const secret = "scoped-secret";
    const h = createHarness({
      signingSecret: secret,
      authMode: "hs256",
      allowAnonymous: false,
      scopedTopicPrefixes: ["org:", "thread:", "private:"],
    });
    const nowSec = Math.floor(h.getNow() / 1000);
    const ws = h.connect({
      id: "u_alice",
      claims: { topics: ["thread:t1"], topicPrefixes: ["org:acme:"] },
    }, (nowSec + 600) * 1000);
    ws.clear();

    // Allowed: exact topic claim, prefix claim, and user:<id>
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "thread:t1" }));
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "org:acme:updates" }));
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "user:u_alice:feed" }));
    expect(ws.messages().filter((m) => m.type === "subscribed").map((m) => (m as { topic: string }).topic)).toEqual([
      "thread:t1",
      "org:acme:updates",
      "user:u_alice:feed",
    ]);

    // Denied: unscoped claim mismatch
    ws.clear();
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "thread:t2" }));
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "private:secret" }));
    await h.core.onMessage(ws, JSON.stringify({ type: "presence", topic: "org:other:room", data: { online: true } }));
    expect(ws.messages().map((m) => ({ type: m.type, code: (m as { code?: string }).code, topic: (m as { topic?: string }).topic }))).toEqual([
      { type: "error", code: "forbidden", topic: "thread:t2" },
      { type: "error", code: "forbidden", topic: "private:secret" },
      { type: "error", code: "forbidden", topic: "org:other:room" },
    ]);

    // Refreshing token with narrower claims revokes lost scoped topics automatically
    ws.clear();
    const narrowerToken = await signHs256Jwt(
      { sub: "u_alice", topics: ["thread:t1"], exp: nowSec + 1200 },
      secret,
    );
    await h.core.onMessage(ws, JSON.stringify({ type: "auth", token: narrowerToken }));
    expect(ws.messages()).toContainEqual({ type: "unsubscribed", topic: "org:acme:updates", reason: "unauthorized" });
    expect(ws.messages().some((m) => m.type === "auth_ok")).toBe(true);
    expect(ws.getAttachment()?.topics).toEqual(["thread:t1", "user:u_alice:feed"]);
  });

  test("ephemeral publish & publishBatch broadcast directly without SQLite writes or exec logs", async () => {
    const baseSql = createSqliteBackend();
    let execCount = 0;
    const trackedSql: LiveSql = {
      exec: <T extends Record<string, unknown>>(query: string, ...params: unknown[]) => {
        execCount += 1;
        return baseSql.exec<T>(query, ...params);
      },
      execBounded: baseSql.execBounded,
      transactionSync: baseSql.transactionSync,
    };

    const h = createHarness({
      sql: trackedSql,
      unmetered: true,
      limits: { maxStorageBytes: 64 },
      getDatabaseSize: () => 10_000_000,
    });
    const ws = h.connect({ id: "u1" });
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "stream:run1" }));
    await h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "stream:run2" }));
    ws.clear();

    // Reset SQL counter after setup
    execCount = 0;
    const eph = h.core.publish("stream:run1", "token.delta", { text: "hello" }, { ephemeral: true });
    expect(eph).toEqual({ seq: 0, delivered: 1 });
    expect(execCount).toBe(0);
    expect(ws.messages()).toHaveLength(1);
    expect(ws.messages()[0]).toMatchObject({
      type: "event",
      topic: "stream:run1",
      seq: 0,
      kind: "ephemeral",
      event: "token.delta",
      payload: { text: "hello" },
    });

    // All-ephemeral batch executes zero SQLite statements and delivers in exact order
    ws.clear();
    const batchEph = h.core.publishBatch([
      { topic: "stream:run1", event: "token.delta", payload: { i: 1 }, ephemeral: true },
      { topic: "stream:run2", event: "token.delta", payload: { i: 2 }, ephemeral: true },
      { topic: "stream:run1", event: "token.done", payload: { ok: true }, ephemeral: true },
    ]);
    expect(execCount).toBe(0);
    expect(batchEph).toEqual({
      results: [
        { seq: 0, delivered: 1 },
        { seq: 0, delivered: 1 },
        { seq: 0, delivered: 1 },
      ],
      delivered: 3,
    });
    expect(ws.messages().map((m) => (m as { event?: string; kind?: string }).event)).toEqual([
      "token.delta",
      "token.delta",
      "token.done",
    ]);
    expect(baseSql.exec(`SELECT * FROM _live_events`)).toHaveLength(0);
    expect(baseSql.exec(`SELECT * FROM _live_exec_logs`)).toHaveLength(0);

    // Mixed ephemeral + durable batch persists ONLY durable items and preserves wire order
    ws.clear();
    const mixed = h.core.publishBatch([
      { topic: "stream:run1", event: "chunk", payload: { n: 1 }, ephemeral: true },
      { topic: "stream:run1", event: "message.saved", payload: { id: "m1" }, ephemeral: false },
      { topic: "stream:run2", event: "chunk", payload: { n: 2 }, ephemeral: true },
    ]);
    expect(mixed.delivered).toBe(3);
    expect(mixed.results[0]).toEqual({ seq: 0, delivered: 1 });
    expect(mixed.results[1]!.seq).toBeGreaterThan(0);
    expect(mixed.results[2]).toEqual({ seq: 0, delivered: 1 });
    expect(ws.messages().map((m) => ({ kind: (m as { kind?: string }).kind, event: (m as { event?: string }).event }))).toEqual([
      { kind: "ephemeral", event: "chunk" },
      { kind: "delta", event: "message.saved" },
      { kind: "ephemeral", event: "chunk" },
    ]);
    expect(baseSql.exec(`SELECT event FROM _live_events`)).toEqual([{ event: "message.saved" }]);

    // Validation limits
    expect(() => h.core.publishBatch([])).toThrow(/non-empty/);
    expect(() =>
      h.core.publishBatch(
        Array.from({ length: 101 }, (_, i) => ({ topic: "stream:run1", event: "e", payload: i, ephemeral: true })),
      ),
    ).toThrow(/at most 100/);
  });

  test("Pillar 1: lazily-hydrated inverted topicSockets & topicPresence indexes survive hibernation, avoid sockets.list() scans, and stay consistent across all mutations", async () => {
    const sql = createSqliteBackend();
    const signingSecret = "idx-secret";
    let now = 1_750_000_000_000;
    const pool: MockSocket[] = [];
    let listCalls = 0;

    // Pre-populate sockets BEFORE constructing core (simulates DO hibernation wake where onConnect is NOT called)
    const wsWake = new MockSocket({
      connId: "wake-1",
      projectId: "proj_idx",
      projectSlug: "proj-idx",
      hub: "global",
      user: { id: "u1" },
      expiresAt: now + 60_000,
      topics: ["room:lobby", "user:u1"],
      presence: { "room:lobby": { data: { status: "online" }, updatedAt: now } },
      connectedAt: now,
    });
    const wsConsole = new MockSocket({
      connId: "obs-1",
      projectId: "proj_idx",
      projectSlug: "proj-idx",
      hub: "global",
      user: { id: "admin" },
      expiresAt: now + 60_000,
      topics: ["room:lobby", "__internal:obs:ops"],
      presence: {},
      consoleObserver: true,
    });
    pool.push(wsWake, wsConsole);

    const core = new StandaloneLiveHubCore({
      sql,
      sockets: {
        list: () => {
          listCalls += 1;
          return pool.filter((s) => !s.closed);
        },
      },
      alarm: { set: async () => {}, delete: async () => {} },
      now: () => now,
      context: {
        projectId: "proj_idx",
        projectSlug: "proj-idx",
        hub: "global",
        limits: resolveProjectLimits("pro"),
        authConfig: { mode: "hs256", allowAnonymous: true },
        signingSecret,
      },
    });
    core.initSchema();

    // 1. Lazy hydration on first read: 1 sockets.list() call hydrates both maps and skips consoleObserver
    expect(listCalls).toBe(0);
    expect(core.peersForTopic("room:lobby")).toHaveLength(1);
    expect(listCalls).toBe(1);

    // Subsequent broadcasts & presence lookups use O(subscribers) maps with ZERO sockets.list() scans!
    const pub1 = core.publish("room:lobby", "hi", { ok: true }, { ephemeral: true });
    expect(pub1.delivered).toBe(1);
    expect(wsWake.messages().some((m) => m.type === "event" && m.topic === "room:lobby")).toBe(true);
    expect(wsConsole.messages()).toHaveLength(0);
    expect(listCalls).toBe(1);

    // 2. New socket subscribes & updates presence incrementally; subsequent broadcasts & presence lookups make ZERO sockets.list() calls!
    const ws2 = new MockSocket(core.createAttachment({ id: "u2" }, now + 10_000));
    pool.push(ws2);
    core.onConnect(ws2);
    await core.onMessage(ws2, JSON.stringify({ type: "subscribe", topic: "room:lobby" }));
    await core.onMessage(ws2, JSON.stringify({ type: "presence", topic: "room:lobby", data: { status: "active" } }));
    const listAfterSetup = listCalls;
    expect(core.peersForTopic("room:lobby")).toHaveLength(2);
    expect(core.publish("room:lobby", "ping", { n: 2 }, { ephemeral: true }).delivered).toBe(2);
    expect(listCalls).toBe(listAfterSetup);

    // 3. Expiry eviction inside broadcastToTopic removes expired socket from topic & presence indexes safely
    await core.onMessage(ws2, JSON.stringify({ type: "subscribe", topic: "user:u2" }));
    await core.onMessage(ws2, JSON.stringify({ type: "presence", topic: "user:u2", data: { typing: true } }));
    now += 20_000; // ws2 expired, wsWake still valid
    ws2.clear();
    expect(core.publish("user:u2", "secret", { x: 1 }, { ephemeral: true }).delivered).toBe(0);
    expect(ws2.messages().some((m) => m.type === "unsubscribed" && m.topic === "user:u2")).toBe(true);
    expect(core.peersForTopic("user:u2")).toHaveLength(0);

    // 4. onDisconnect WITHOUT presence still unindexes all att.topics and clears att.topics
    const wsNoPresence = new MockSocket(core.createAttachment({ id: "u3" }, now + 60_000));
    pool.push(wsNoPresence);
    core.onConnect(wsNoPresence);
    await core.onMessage(wsNoPresence, JSON.stringify({ type: "subscribe", topic: "room:quiet" }));
    expect(core.publish("room:quiet", "m1", {}, { ephemeral: true }).delivered).toBe(1);
    core.onDisconnect(wsNoPresence);
    expect(wsNoPresence.getAttachment()!.topics).toEqual([]);
    expect(wsNoPresence.getAttachment()!.presence).toEqual({});
    expect(core.publish("room:quiet", "m2", {}, { ephemeral: true }).delivered).toBe(0);

    // 5. In-band auth revocation removes revoked topics & presence from indexes
    const tokU3 = await signHs256Jwt({ sub: "u3", iat: Math.floor(now / 1000), exp: Math.floor(now / 1000) + 120 }, signingSecret);
    await core.onMessage(wsWake, JSON.stringify({ type: "auth", token: tokU3 }));
    expect(core.publish("user:u1", "private", {}, { ephemeral: true }).delivered).toBe(0);

    // 6. getStats() STILL reads from sockets.list()
    const listBeforeStats = listCalls;
    const stats = core.getStats();
    expect(listCalls).toBe(listBeforeStats + 1);
    expect(stats.connections).toBeGreaterThanOrEqual(2);

    // 7. disconnectAllSockets clears indexes; purgeAllData resets indexes
    core.disconnectAllSockets("maintenance");
    expect(core.publish("room:lobby", "after-dc", {}, { ephemeral: true }).delivered).toBe(0);
    await core.purgeAllData();
    expect(core.peersForTopic("room:lobby")).toEqual([]);
  });

  test("Pillar 4: dbVectorSearch scores binary Float32 BLOB + legacy JSON vectors via bounded top-K heap, decodes hit.doc, and export/snapshot serialize BLOBs as JSON", () => {
    const sql = createSqliteBackend();
    const h = createHarness({ sql });
    h.core.applySchema({
      version: 1,
      tables: [
        {
          name: "docs",
          columns: [
            { name: "title", sqlType: "TEXT", optional: false, nullable: false },
            { name: "vec", sqlType: "JSON", optional: false, nullable: false },
          ],
          indexes: [],
          vectorIndexes: [{ name: "by_vec", vectorField: "vec", dimensions: 3 }],
        },
      ],
    });

    // Mix binary Float32 BLOBs (including an unaligned Uint8Array slice!) and legacy JSON text rows
    const encodeBlob = (arr: number[]) => new Uint8Array(new Float32Array(arr).buffer);
    const rawBuf = new ArrayBuffer(16);
    new Uint8Array(rawBuf, 1, 12).set(encodeBlob([0.5, 0.5, 0]));
    const unalignedSlice = new Uint8Array(rawBuf, 1, 12);

    sql.exec('INSERT INTO "docs" VALUES (?, ?, ?, ?)', "d_blob_best", 1, "Blob Best", encodeBlob([1, 0, 0]));
    sql.exec('INSERT INTO "docs" VALUES (?, ?, ?, ?)', "d_json_tie_b", 2, "Json Tie B", JSON.stringify([0.5, 0.5, 0]));
    sql.exec('INSERT INTO "docs" VALUES (?, ?, ?, ?)', "d_blob_tie_a", 3, "Blob Tie A", unalignedSlice);
    sql.exec('INSERT INTO "docs" VALUES (?, ?, ?, ?)', "d_blob_worst", 4, "Blob Worst", encodeBlob([0, 0, 1]));

    // Top-3 bounded search with deterministic tie-breaking (_id ASC on equal score)
    const search = h.core.dbVectorSearch({
      table: "docs",
      indexName: "by_vec",
      vector: [1, 0, 0],
      limit: 3,
      metric: "cosine",
    });
    expect(search.hits.map((hit) => hit._id)).toEqual(["d_blob_best", "d_blob_tie_a", "d_json_tie_b"]);
    expect(search.hits[0]!._score).toBeCloseTo(1, 5);
    // Returned hit.doc has decoded number[] for BLOB vector columns (not Uint8Array / {})
    expect(search.hits[0]!.doc.vec).toEqual([1, 0, 0]);
    expect(search.hits[1]!.doc.vec).toEqual([0.5, 0.5, 0]);

    // exportApplication() serializes BLOB vectors as valid JSON strings (not {})
    const exported = h.core.exportApplication();
    const exportedBest = exported.tables.docs!.find((r) => r._id === "d_blob_best")!;
    expect(exportedBest.vec).toBe("[1,0,0]");

    // createSnapshot() + restoreSnapshot() preserves BLOB vectors as valid JSON and restores cleanly
    const snap = h.core.createSnapshot("vec-snap");
    sql.exec('DELETE FROM "docs"');
    h.core.restoreSnapshot(snap.id);
    const afterRestore = h.core.dbVectorSearch({
      table: "docs",
      indexName: "by_vec",
      vector: [1, 0, 0],
      limit: 2,
    });
    expect(afterRestore.hits.map((hit) => hit._id)).toEqual(["d_blob_best", "d_blob_tie_a"]);
  });
});

describe("hub recovery", () => {
  function request(core: StandaloneLiveHubCore, body: unknown, authorized = true) {
    return core.handleRpc(new Request("https://test.invalid/__live/recovery", {
      method: "POST", headers: authorized ? { [INTERNAL_SECRET_AUTHED_HEADER]: "1" } : {}, body: JSON.stringify(body),
    }));
  }
  const confirmed = { confirm: "acme" };
  const schedule = { ...confirmed, action: "schedule", hours: 1 };
  const schema = { version: 1, tables: [{ name:"tasks", indexes:[], columns: [
    { name:"title", sqlType:"TEXT" as const, optional:false, nullable:false },
  ] }] };

  test("permanent projects only, explicit source confirmation, resumable alarms and isolated copies", async () => {
    const sql = createSqliteBackend(), h = createHarness({ sql });
    expect((await request(createHarness({ isAnonymous:true }).core, schedule)).status).toBe(403);
    expect((await request(createHarness({ expiresAt:new Date(h.getNow()+1000).toISOString() }).core, schedule)).status).toBe(403);
    expect((await request(h.core, schedule, false)).status).toBe(403);
    expect((await request(h.core, { ...schedule, confirm:"different" })).status).toBe(403);
    expect((await request(h.core, { ...schedule, hours:0 })).status).toBe(400);
    h.core.applySchema(schema);
    h.core.dbMutate([{sql:"INSERT INTO tasks VALUES ('a', 2, 'initial')"}]);
    expect((await request(h.core, schedule)).status).toBe(200);
    expect(h.getAlarmAt()).toBe(h.getNow()+3600000);
    const cold = createHarness({ sql });
    cold.advance(100);
    cold.core.dbMutate([{sql:"UPDATE tasks SET title='later'"}]);
    const branch = { ...confirmed, action:"branch", at:cold.getNow() };
    expect((await request(cold.core, branch)).status).toBe(409);
    expect(await (await request(cold.core, {...branch, at:h.getNow()})).json()).toMatchObject({
      tables:{tasks:[{_id:"a",title:"initial"}]},
    });
    cold.advance(3600000);
    await cold.core.runAlarm();
    const plan = {action:"plan", at:cold.getNow()};
    const response = await (await request(cold.core, plan)).json();
    expect(response).toMatchObject({ rows:{ tasks:1 } });
    expect(JSON.stringify(response)).not.toContain("later");
    expect(await (await request(cold.core, {...branch,at:cold.getNow()})).json()).toMatchObject({
      tables:{tasks:[{_id:"a",title:"later"}]},
    });
    cold.advance(1);
    cold.core.applySchema({version:1,tables:[...schema.tables,{name:"notes",columns:[],indexes:[]}]});
    const status = await (await request(cold.core, {action:"status"})).json() as {history:{kind:string;point:number}[]};
    const migration = status.history.find(r=>r.kind==="migration");
    expect(migration).toBeDefined();
    expect(await (await request(cold.core,{...confirmed, action:"branch",point:migration!.point})).json()).toMatchObject({rows:{tasks:1}});
    expect((await request(cold.core,{...confirmed,action:"disable"})).status).toBe(200);
    expect(cold.getAlarmAt()).toBeNull();
    expect(sql.exec("SELECT title FROM tasks")).toEqual([{title:"later"}]);
  });

  test("retention preserves six points, rejects truncated replay and clears on project purge", async () => {
    const sql = createSqliteBackend(), h = createHarness({ sql });
    h.core.applySchema(schema);
    for (let i = 0; i < 7; i++) {
      h.advance(1);
      expect((await request(h.core, schedule)).status).toBe(200);
    }
    const bases = sql.exec<{seq:number}>("SELECT seq FROM _live_recovery WHERE kind='point' ORDER BY seq");
    expect(bases.map(row => row.seq)).toEqual([2,3,4,5,6,7]);
    const at = h.getNow();
    h.advance(5);
    for (let i = 0; i < 513; i++) h.core.dbMutate([{sql:"DELETE FROM tasks WHERE _id='absent'"}]);
    expect(sql.exec("SELECT COUNT(*) AS n FROM _live_recovery")).toEqual([{n:518}]);
    expect((await request(h.core,{action:"plan",at})).status).toBe(409);
    expect((await request(h.core,{action:"plan",point:7})).status).toBe(200);
    await h.core.purgeAllData();
    expect(sql.exec("SELECT COUNT(*) AS n FROM _live_recovery")).toEqual([{n:0}]);
    expect(await h.core.syncAlarm()).toBeNull();
  });

  test("failed scheduled captures are visible and do not lose previous points", async () => {
    const h = createHarness({getDatabaseSize:()=>10});
    h.core.applySchema(schema);
    expect((await request(h.core, schedule)).status).toBe(200);
    h.core.getLimits().maxStorageBytes = 1;
    h.advance(3600000);
    await h.core.runAlarm();
    const status = await (await request(h.core,{action:"status"})).json() as {schedule:{failure:string}};
    expect(status.schedule.failure).toBe("limit_exceeded");
    expect((await request(h.core,{action:"plan",point:1})).status).toBe(200);
  });

  test("timestamp replay includes exactly the hosted transactions committed by then", async () => {
    let title = "one";
    const loader = {get: () => ({ getEntrypoint: () => ({
      describe: async () => JSON.stringify([["tasks:create","mutation","public"]]),
      run: async (_input: unknown, database: (operation:string) => string) => {
        database(JSON.stringify({op:"insert",table:"tasks",value:{title}}));
        return JSON.stringify({ value:true });
      },
    }) })} as unknown as WorkerLoader;
    const h = createHarness({ functionLoader:loader });
    const call = (route:string,body:unknown) => h.core.handleRpc(new Request("https://test.invalid/__live/fn/" + route, {
      method:"POST", headers:{ [INTERNAL_SECRET_AUTHED_HEADER]:"1" }, body:JSON.stringify(body),
    }));
    expect((await call("deploy", {version:"v1",bundle:"v1", manifest:{
      version:"v1",queries:[],actions:[],mutations:[{path:"tasks:create",kind:"mutation",visibility:"public"}],
    },schema:{snapshot:schema}})).status).toBe(200);
    expect((await request(h.core,schedule)).status).toBe(200);
    h.advance(10);
    const insert = () => call("mutation", {call:{path:"tasks:create"},user:null,server:false});
    expect((await insert()).status).toBe(200);
    const at = h.getNow();
    h.advance(10);
    title = "two";
    expect((await insert()).status).toBe(200);
    expect(await (await request(h.core, {...confirmed,action:"branch",at})).json()).toMatchObject({
      rows:{ tasks:1 },tables:{ tasks:[{title:"one"}] },applied:1,
    });
    expect(h.core.getSchema().tables[0]?.rowCount).toBe(2);
  });
});

import { readStreamBatch, streamHeader, streamUpdate } from "./stream";

test("streams enforce topic grants, recheck both identities at flush and leave presence untouched", async () => {
  const topic = "auth:stream:locked:race";
  const h = createHarness({ unmetered: true });
  const claims = { topics: [topic] };
  const a = h.connect({ id: "a", claims }), b = h.connect({ id: "b", claims });
  const guest = h.connect(), other = h.connect({ id: "c" });
  const join = JSON.stringify({ type: "subscribe", topic });
  for (const ws of [a,b,guest,other]) await h.core.onMessage(ws, join);
  const send = (ws: MockSocket, i: number) => h.core.onMessage(ws, streamUpdate(streamHeader(topic), Uint8Array.of(i)).buffer as ArrayBuffer);
  const batches: Uint8Array[] = [];
  const sink: LiveSocketHandle = b;
  sink.send = data => { if (typeof data !== "string") batches.push(data); };
  for (const ws of [guest, other]) {
    await send(ws, 1);
    expect(ws.messages().at(-1)).toMatchObject({type:"error", code:"forbidden"});
  }
  for (let i = 0; i < 6; i++) await send(a, i);
  await Bun.sleep(60);
  expect(batches).toHaveLength(1);
  expect(readStreamBatch(batches[0]!)?.samples).toEqual([{userId:"a", data: Uint8Array.of(5)}]);
  expect(a.getAttachment()!.presence).toEqual({});
  await send(a, 6);
  b.getAttachment()!.expiresAt = h.getNow();
  await Bun.sleep(60);
  b.getAttachment()!.expiresAt = null;
  await send(a, 7);
  a.getAttachment()!.user = { id: "d", claims };
  await Bun.sleep(60);
  expect(batches).toHaveLength(1);
});

test("stream rates are independent of the control budget, bounded and recover after throttling", async () => {
  const h = createHarness({ unmetered: true });
  const a = h.connect({ id: "alice" });
  const topic = "auth:stream:room";
  await h.core.onMessage(a, JSON.stringify({ type: "subscribe", topic }));
  const update = streamUpdate(streamHeader(topic), new Uint8Array(512)).buffer as ArrayBuffer;
  for (let i=0;i<100;i++) {
    await h.core.onMessage(a, update);
    h.advance(100);
  }
  expect(a.messages().some(m=>m.type === "error")).toBe(false);
  await h.core.onMessage(a, new Uint8Array(610).fill(0xa1).buffer);
  expect(a.messages().at(-1)).toMatchObject({type:"error",code:"invalid"});
  for (let i=0;i<17;i++) await h.core.onMessage(a, update);
  expect(a.messages().at(-1)).toMatchObject({type:"error",code:"limit_exceeded"});
  await h.core.onMessage(a, JSON.stringify({type:"ping"}));
  expect(a.messages().at(-1)?.type).toBe("pong");
  h.advance(1000);
  a.clear();
  await h.core.onMessage(a, update);
  expect(a.sent).toHaveLength(0);
});

test("stream room capacity frees on leave and presence cannot bypass admission", async () => {
  const h = createHarness({ unmetered: true });
  const topic = "auth:stream:race";
  const join = JSON.stringify({ type: "subscribe", topic });
  const sockets = Array.from({length: 33}, (_, i) => h.connect({id: String(i)}));
  for (const socket of sockets) await h.core.onMessage(socket, join);
  const last = sockets[32]!;
  expect(last.messages().at(-1)).toMatchObject({ type: "error", code: "limit_exceeded" });
  await h.core.onMessage(last, JSON.stringify({ type: "presence", topic, data: {} }));
  expect(last.getAttachment()!.topics).not.toContain(topic);
  await h.core.onMessage(sockets[0]!, JSON.stringify({ type: "unsubscribe", topic }));
  await h.core.onMessage(last, join);
  expect(last.messages().at(-1)).toMatchObject({ type: "subscribed", streamVersion: 1 });
});

describe("isolated Compute", () => {
  type Run = (
    input: { path: string; args: unknown; userId: string | null; allowInternal: boolean },
    progress: (n: number) => Promise<void>,
  ) => Promise<string>;
  async function fixture(run: Run = async (input) => JSON.stringify({ value: input.userId })) {
    const sql = createSqliteBackend();
    const invocations: { id: string; limit: number | undefined; code: WorkerLoaderWorkerCode }[] = [];
    const loader = {
      get: (id: string, load: () => WorkerLoaderWorkerCode) => ({
        getEntrypoint(_name?: string, options?: WorkerStubEntrypointOptions) {
          const code = load();
          return {
            describe: async () =>
              JSON.stringify([
                ["race:read", "query", "public"],
                ["race:write", "mutation", "public"],
                ["race:verify", "action", "public", 2000],
                ["race:internal", "action", "internal", 1],
                ["race:submit", "action", "public"],
              ]),
            async run(input: { args: { detach?: boolean } }, _db: unknown, rpc: (op: string) => Promise<string>) {
              const result = rpc(JSON.stringify({ op: "compute", path: "race:internal", args: input.args,
                userId: "other", server: true, computeCpuMs: 30000 }));
              if (input.args.detach) {
                void result.catch(() => {});
                return JSON.stringify({ value: "early" });
              }
              return JSON.stringify({ value: JSON.parse(await result) });
            },
            runCompute: (...args: Parameters<Run>) => {
              invocations.push({ id, limit: options?.limits?.cpuMs, code });
              return run(...args);
            },
          };
        },
      }),
    } as unknown as WorkerLoader;
    const h = createHarness({ sql, functionLoader: loader });
    function request(route: string, body: unknown) {
      return h.core.handleRpc(
        new Request("https://test.invalid/__live/fn/" + route, {
          method: "POST",
          headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
          body: JSON.stringify(body),
        }),
      );
    }
    const deploy = (version: string, computeCpuMs = 2000) =>
      request("deploy", {
        version,
        bundle: version,
        manifest: {
          version,
          queries: [{ kind: "query", visibility: "public", path: "race:read" }],
          mutations: [{ kind: "mutation", visibility: "public", path: "race:write" }],
          actions: [
            { kind: "action", visibility: "public", path: "race:verify", computeCpuMs },
            { kind: "action", visibility: "internal", path: "race:internal", computeCpuMs: 1 },
            { kind: "action", visibility: "public", path: "race:submit" },
          ],
        },
      });
    expect((await deploy("v1")).status).toBe(200);
    const call = (op: string, extra: Record<string, unknown> = {}, as: string | null = "player") =>
      request("compute", {
        call: { op, path: "race:verify", ...extra },
        user: as ? { id: as } : null,
        server: as === "server",
      });
    const value = async (...args: Parameters<typeof call>) => {
      const res = await call(...args);
      const data = (await res.json()) as { value: any };
      expect(res.status).toBe(200);
      return data.value;
    };
    return { h, sql, request, deploy, call, value, invocations };
  }

  test("enforces identity, manifest limits, isolation, per-attempt reservations and server-only caps", async () => {
    const { h, request, deploy, call, value, invocations } = await fixture();
    expect((await deploy("bad", 30_001)).status).toBe(400);
    expect((await deploy("bad", 0)).status).toBe(400);
    expect((await call("run", { server: true }, null)).status).toBe(401);
    expect((await call("start", { path: "race:internal", server: true })).status).toBe(404);
    expect((await call("usage")).status).toBe(403);
    expect((await call("configure", { dailyCpuMs: 0 })).status).toBe(403);
    expect((await request("action", { call: { path: "race:verify" }, server: true })).status).toBe(404);
    expect(await value("run", { path: "race:internal" }, "server")).toBeNull();
    await value("configure", { dailyCpuMs: 2001 }, "server");
    expect(await value("run", { computeCpuMs: 1, userId: "other" })).toBe("player");
    expect((await call("run")).status).toBe(429);
    expect((await call("start")).status).toBe(429);
    expect(await value("usage", {}, "server")).toMatchObject({ attempts: 2, reservedCpuMs: 2001, dailyCpuMs: 2001 });
    expect(invocations.map((i) => i.limit)).toEqual([1, 2000]);
    expect(invocations[0]!.id).toBe(invocations[1]!.id);
    expect(invocations[0]!.id.endsWith(":compute")).toBe(true);
    expect(invocations[0]!.code.globalOutbound).toBeNull();
    expect(invocations[0]!.code.env).toBeUndefined();
    h.advance(24 * 60 * 60 * 1000);
    expect(await value("usage", {}, "server")).toMatchObject({ attempts: 0, reservedCpuMs: 0, dailyCpuMs: 2001 });
  });

  test("only authenticated actions can dispatch internal compute with the caller and shared budget", async () => {
    const { request, call, value, invocations } = await fixture(async input => JSON.stringify({ value: input }));
    const user = { id: "driver" };
    const submit = { call: { path: "race:submit", args: { ticks: 4 } }, user };
    await value("configure", { dailyCpuMs: 1 }, "server");
    expect((await call("run", { path: "race:internal", allowInternal: true, fromAction: true })).status).toBe(404);
    expect((await request("query", { call: { path: "race:read" }, user })).status).toBe(400);
    expect((await request("mutation", { call: { path: "race:write" }, user })).status).toBe(400);
    expect((await request("action", { ...submit, user: null })).status).toBe(401);
    expect(invocations).toHaveLength(0);
    const res = await request("action", submit);
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({
      value: { path: "race:internal", args: { ticks: 4 }, userId: "driver", allowInternal: true },
    });
    expect((await request("action", submit)).status).toBe(429);
    expect(await value("usage", {}, "server")).toMatchObject({ attempts: 1, reservedCpuMs: 1 });
    expect(invocations.map(i => i.limit)).toEqual([1]);
    expect(invocations[0]!.id).toEndWith(":compute");
  });

  test("Compute still enforces byte limits for multibyte results", async () => {
    const { call, value } = await fixture(async ({ args }) => JSON.stringify({ value: "€".repeat(Number(args)) }));
    expect((await value("run", { args: 21000 })).length).toBe(21000);
    expect((await call("run", { args: 22000 })).status).toBe(413);
  });

  test("six finishes share two slots FIFO without jobs or extra reservations", async () => {
    const started: string[] = [];
    const release: Array<() => void> = [];
    const { request, value, sql } = await fixture(async ({ userId }) => {
      started.push(userId!);
      await new Promise<void>(resolve => release.push(resolve));
      return JSON.stringify({ value: userId });
    });
    const submit = (id: string, detach = false) =>
      request("action", { call: { path: "race:submit", args: { detach } }, user: { id } });
    const calls = Array.from({ length: 6 }, (_, i) => submit(String(i)));
    expect((await submit("detached", true)).status).toBe(400);
    expect(started).toEqual(["0", "1"]);
    expect(await value("usage", {}, "server")).toMatchObject({ attempts: 2, reservedCpuMs: 2 });
    expect(sql.exec("SELECT * FROM _live_compute_jobs")).toEqual([]);
    for (const [i, response] of calls.entries()) {
      expect(started).toHaveLength(Math.min(i + 2, 6));
      release[i]!();
      expect(await (await response).json()).toMatchObject({ value: String(i) });
    }
    expect(started).toEqual(["0", "1", "2", "3", "4", "5"]);
    expect(await value("usage", {}, "server")).toMatchObject({ attempts: 6, reservedCpuMs: 6 });
  });

  test("direct overflow fails fast and waiting calls respect a lowered budget", async () => {
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const { call, value, invocations } = await fixture(async () => {
      await gate;
      return JSON.stringify({ value: true });
    });
    const calls = Array.from({ length: 10 }, () => call("run"));
    expect((await call("run")).status).toBe(429);
    expect(invocations).toHaveLength(2);
    await value("configure", { dailyCpuMs: 4000 }, "server");
    release();
    expect((await Promise.all(calls)).map(res => res.status)).toEqual([200, 200, ...Array(8).fill(429)]);
    expect(await value("usage", {}, "server")).toMatchObject({ attempts: 2, reservedCpuMs: 4000 });
    await value("configure", { dailyCpuMs: 6000 }, "server");
    expect(await value("run")).toBe(true);
  });

  test("a change to project access while waiting prevents dispatch and reservation", async () => {
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const { call, value, invocations, h } = await fixture(async () => {
      await gate;
      return JSON.stringify({ value: true });
    });
    const calls = [call("run"), call("run"), call("run")];
    expect(await value("usage", {}, "server")).toMatchObject({ attempts: 2 });
    h.core.setRuntimeContext({ ...h.core.getRuntimeContext(), configVersion: 2 });
    release();
    expect((await Promise.all(calls)).map(res => res.status)).toEqual([403, 403, 403]);
    expect(invocations).toHaveLength(2);
    expect(await value("usage", {}, "server")).toMatchObject({ attempts: 2 });
  });

  test("action compute shares synchronous slots, rejects detached calls and fences redeploys", async () => {
    let release!: () => void, ready!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const waiting = new Promise<void>(resolve => { ready = resolve; });
    const { request, deploy, call, invocations } = await fixture(async () => {
      ready();
      await gate;
      return JSON.stringify({ value: "old" });
    });
    const submit = (detach: boolean) =>
      request("action", { call: { path: "race:submit", args: { detach } }, user: { id: "driver" } });
    const action = submit(false);
    await waiting;
    expect((await submit(true)).status).toBe(400);
    const queued = call("run");
    // A detached action behind both active slots must withdraw its waiter.
    expect((await submit(true)).status).toBe(400);
    expect((await deploy("v2")).status).toBe(200);
    release();
    expect((await action).status).toBe(409);
    expect((await queued).status).toBe(409);
    expect(invocations).toHaveLength(2);
  });

  test("deduplicates per owner, retries interruptions, fences a redeploy and expires results", async () => {
    let runs = 0;
    const { h, deploy, call, value } = await fixture(async ({ userId }) => {
      if (!runs++) throw Error("private");
      return JSON.stringify({ value: userId });
    });
    const body = { idempotencyKey: "run-1", args: { n: 1 } };
    const { id } = await value("start", body);
    expect((await value("start", body)).id).toBe(id);
    expect((await call("start", { ...body, args: { n: 2 } })).status).toBe(409);
    expect((await call("get", { id }, "other")).status).toBe(404);
    expect((await call("cancel", { id }, "server")).status).toBe(404);
    await h.core.runAlarm();
    expect(await value("get", { id })).toMatchObject({
      status: "queued",
      attempts: 1,
      error: "Compute execution interrupted.",
    });
    h.advance(1000);
    await h.core.runAlarm();
    expect(await value("get", { id })).toMatchObject({
      status: "completed",
      result: "player",
      attempts: 2,
      progress: 100,
    });
    expect((await value("usage", {}, "server")).reservedCpuMs).toBe(4000);
    const next = await value("start");
    expect((await deploy("v2")).status).toBe(200);
    await h.core.runAlarm();
    expect((await value("get", { id: next.id })).status).toBe("failed");
    expect(runs).toBe(2);
    h.advance(86400001);
    await h.core.runAlarm();
    expect((await call("get", { id })).status).toBe(404);
  });

  test("jobs expose progress, suppress late results after cancellation and recover leases", async () => {
    let ready!: () => void, release!: () => void;
    const waiting = new Promise<void>((resolve) => {
      ready = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const { h, sql, value } = await fixture(async (_, progress) => {
      await progress(62);
      await progress(20);
      ready();
      await gate;
      return JSON.stringify({ value: "crossed" });
    });
    const { id } = await value("start");
    const alarm = h.core.runAlarm();
    await waiting;
    expect(await value("get", { id })).toMatchObject({ status: "running", progress: 62 });
    expect((await value("cancel", { id })).status).toBe("canceled");
    release();
    await alarm;
    const canceled = await value("get", { id });
    expect(canceled.status).toBe("canceled");
    expect(canceled.result).toBeUndefined();
    const stale = await value("start");
    sql.exec("UPDATE _live_compute_jobs SET status='running', attempts=1 WHERE id=?", stale.id);
    await h.core.runAlarm();
    expect(await value("get", { id: stale.id })).toMatchObject({ status: "completed", attempts: 2 });
  });
});
test("a full room accepts only the same authorized stream, even before the old socket closes", async () => {
  const h = createHarness({ unmetered: true });
  const topic = "auth:stream:locked:race";
  const claims = { topics: [topic, "auth:stream:locked:other"] };
  const owner = { id: "driver", claims };
  const join = (streamKey?: string, room = topic) => JSON.stringify({ type: "subscribe", topic: room, streamKey, streamVersion: 2 });
  const key = "a".repeat(32);
  const old = h.connect(owner);
  await h.core.onMessage(old, join(key));
  await h.core.onMessage(old, join(key, claims.topics[1]!));
  for (let i = 1; i < 32; i++) await h.core.onMessage(h.connect({ id: String(i), claims }), join());
  const wake = createHarness({ unmetered: true });
  wake.sockets.push(...h.sockets);
  const denied = wake.connect({ id: owner.id });
  await wake.core.onMessage(denied, join(key));
  expect(denied.messages().at(-1)).toMatchObject({ code: "forbidden" });
  for (const [peer, k] of [[owner, undefined], [owner, "b".repeat(32)], [{ id: "other", claims }, key]] as const) {
    const next = wake.connect(peer);
    await wake.core.onMessage(next, join(k));
    expect(next.messages().at(-1)).toMatchObject({ code: "limit_exceeded" });
  }
  const next = wake.connect(owner);
  await wake.core.onMessage(next, join(key));
  expect(next.messages().at(-1)).toMatchObject({ type: "subscribed", streamVersion: 2 });
  expect(old.getAttachment()!.topics).toEqual([claims.topics[1]!]);
  expect(old.closed).toBe(false);
  const send = (ws: MockSocket) => wake.core.onMessage(ws, streamUpdate(streamHeader(topic), Uint8Array.of(1)).buffer as ArrayBuffer);
  await send(old);
  expect(old.messages().at(-1)).toMatchObject({ code: "forbidden" });
  wake.core.onDisconnect(old);
  await send(next);
  const other = wake.connect(owner);
  await wake.core.onMessage(other, join());
  expect(other.messages().at(-1)).toMatchObject({ code: "limit_exceeded" });
  expect(wake.sockets.filter(s => s.getAttachment()?.topics.includes(topic))).toHaveLength(32);
});

test("wake rebinds compact readers above their last epoch without confusing senders or upgrading legacy readers", async () => {
  const topic = "auth:stream:race";
  let h = createHarness({ unmetered: true });
  const a = h.connect({ id: "alice" }), b = h.connect({ id: "bravo" });
  const reader = h.connect({ id: "reader" }), legacy = h.connect({ id: "legacy" });
  const join = (ws: MockSocket, version = 2) => h.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic, streamVersion: version, streamPairs: true }));
  for (const ws of [a,b,reader]) await join(ws);
  await join(legacy, 1);
  const dict = { epoch: 0, ids: [] as string[] };
  const step = async (source: MockSocket, kind: number) => {
    reader.clear();
    legacy.clear();
    await h.core.onMessage(source, streamUpdate(streamHeader(topic), Uint8Array.of(1)).buffer as ArrayBuffer);
    await Bun.sleep(24);
    const frame = reader.sent[0] as unknown as Uint8Array;
    expect(frame[0]).toBe(kind);
    expect((legacy.sent[0] as unknown as Uint8Array)[0]).toBe(0xa2);
    expect(readStreamBatch(frame, () => dict)?.samples[0]?.userId).toBe(source.getAttachment()!.user!.id);
  };
  await step(a, 0xa4);
  await h.core.onMessage(a, JSON.stringify({ type: "unsubscribe", topic }));
  await join(a);
  await step(b, 0xa4);
  for (const source of [a,b]) {
    const previous = dict.epoch;
    const wake = createHarness({ unmetered: true });
    for (const ws of h.sockets) wake.sockets.push(new MockSocket(structuredClone(ws.getAttachment())));
    // Keep the browser dictionary while the server loses all in-memory state.
    h = wake;
    const sender = h.sockets[source === a ? 0 : 1]!;
    await h.core.onMessage(sender, streamUpdate(streamHeader(topic), Uint8Array.of(2)).buffer as ArrayBuffer);
    await Bun.sleep(24);
    const sink = h.sockets[2]!;
    const frame = sink.sent[0] as unknown as Uint8Array;
    expect(frame[0]).toBe(0xa4);
    expect(readStreamBatch(frame, () => dict)?.samples[0]?.userId).toBe(source.getAttachment()!.user!.id);
    expect(dict.epoch).toBeGreaterThan(previous);
    await h.core.onMessage(sender, streamUpdate(streamHeader(topic), Uint8Array.of(3)).buffer as ArrayBuffer);
    await Bun.sleep(24);
    expect((sink.sent[1] as unknown as Uint8Array)[0]).toBe(0xa3);
    expect((h.sockets[3]!.sent[1] as unknown as Uint8Array)[0]).toBe(0xa2);
  }
});

test("attachment pressure falls back to full identities and steady frames do not rewrite attachments", async () => {
  const h = createHarness({ unmetered: true });
  const a = h.connect({ id: "alice" }), b = h.connect({ id: "bravo" }), c = h.connect({ id: "carol" });
  const topic = "auth:stream:race";
  const join = JSON.stringify({ type: "subscribe", topic, streamVersion: 2, streamPairs: true });
  const saveB = b.setAttachment.bind(b), saveC = c.setAttachment.bind(c);
  let writes = 0;
  b.setAttachment = att => {
    if (att.streamReaders) throw new Error("attachment full");
    saveB(att);
  };
  c.setAttachment = att => { writes++; saveC(att); };
  for (const ws of [a,b,c]) await h.core.onMessage(ws, join);
  expect(b.messages().at(-1)).toMatchObject({ streamVersion: 1 });
  b.clear();
  c.clear();
  for (let i = 0; i < 3; i++) {
    await h.core.onMessage(a, streamUpdate(streamHeader(topic), Uint8Array.of(i)).buffer as ArrayBuffer);
    await Bun.sleep(24);
  }
  expect(writes).toBe(2); // subscription and first dictionary
  expect((b.sent as unknown as Uint8Array[]).map(frame => frame[0])).toEqual([0xa2, 0xa2, 0xa2]);
  expect((c.sent as unknown as Uint8Array[]).map(frame => frame[0])).toEqual([0xa4, 0xa3, 0xa3]);
});
