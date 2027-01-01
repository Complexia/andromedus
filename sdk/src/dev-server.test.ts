import { describe, expect, test } from "bun:test";
import { createHash, randomBytes } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { connect as netConnect, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  createLiveClient,
  type LiveEventMessage,
  type LivePresencePeer,
} from "./index.js";
import { runCodegen } from "./codegen.js";
import { clearDevStartupCache, startLocalDevServer } from "./dev-server.js";
import {
  ROW_DIFF_EVENT,
  type QueryReactivitySpec,
  type ReactivityEngineStats,
  type RowDiffPayload,
} from "./reactivity.js";
import { createClientToken, createLiveServer, verifyWebhookSignature } from "./server.js";
import {
  AndromedusError,
  DurangoLiveError,
  LEGACY_WEBHOOK_SIGNATURE_HEADER,
  LEGACY_WEBHOOK_TIMESTAMP_HEADER,
  WEBHOOK_SIGNATURE_HEADER,
  WEBHOOK_TIMESTAMP_HEADER,
  WS_SUBPROTOCOL_PK_PREFIX,
  WS_SUBPROTOCOL_V1,
  type WebSocketConstructor,
} from "./types.js";

async function waitFor<T>(fn: () => T | undefined | false, timeoutMs = 3_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = fn();
    if (val) return val;
    await new Promise((r) => setTimeout(r, 15));
  }
  throw new Error("Timed out waiting for condition");
}

describe("Local Andromedus dev server (E2E with real SDK client & server)", () => {
  test("serves /healthz, CORS preflight, pub/sub, invalidation, replay, resync, presence, and token auth", async () => {
    const dev = await startLocalDevServer({
      port: 0,
      project: "acme-local",
      dbPath: ":memory:",
      maxRingEventsPerTopic: 3,
      tickIntervalMs: 0,
    });

    const server = createLiveServer({
      url: dev.url,
      project: dev.project,
      secretKey: dev.credentials.secretKey,
    });

    try {
      // 1. Health check & CORS
      const healthRes = await fetch(`${dev.url}/healthz`, {
        headers: { Origin: "http://localhost:3000" },
      });
      expect(healthRes.status).toBe(200);
      expect(healthRes.headers.get("access-control-allow-origin")).toBe("http://localhost:3000");
      const health = (await healthRes.json()) as { ok: boolean; mode: string; project: string };
      expect(health.ok).toBe(true);
      expect(health.mode).toBe("local");
      expect(health.project).toBe("acme-local");

      const optRes = await fetch(`${dev.url}/v1/projects/acme-local/publish`, {
        method: "OPTIONS",
        headers: { Origin: "http://localhost:3000" },
      });
      expect(optRes.status).toBe(204);

      // 2. Real client subscribe + publish + invalidate + presence
      const events1: LiveEventMessage[] = [];
      const peers1: LivePresencePeer[][] = [];
      const client1 = createLiveClient({
        url: dev.url,
        project: dev.project,
        publishableKey: dev.credentials.publishableKey,
        pingIntervalMs: 0,
        idleCloseMs: 60_000,
      });

      const unsub1 = client1.subscribe("board:1", {
        onEvent: (e) => events1.push(e),
      });
      const pres1 = client1.joinPresence("board:1", { cursor: { x: 10, y: 20 } }, (peers) => {
        peers1.push(peers);
      });

      await waitFor(() => peers1.some((list) => list.length === 1));
      const httpPeers = await server.presence("board:1");
      expect(httpPeers).toHaveLength(1);
      expect(httpPeers[0]!.data).toEqual({ cursor: { x: 10, y: 20 } });

      // Publish delta
      const pub1 = await server.publish("board:1", { event: "card.added", payload: { id: "c1" } });
      expect(pub1).toEqual({ seq: 1, delivered: 1 });
      await waitFor(() => events1.length === 1);
      expect(events1[0]!.event).toBe("card.added");
      expect(events1[0]!.payload).toEqual({ id: "c1" });
      expect(events1[0]!.kind).toBe("delta");

      // Invalidate topic
      const inv = await server.invalidate(["board:1"]);
      expect(inv.seqs["board:1"]).toBe(2);
      expect(inv.delivered).toBe(1);
      await waitFor(() => events1.length === 2);
      expect(events1[1]!.kind).toBe("invalidate");

      // 3. Disconnect & reconnect replay (`since`) while missed events are in ring buffer
      client1.disconnect();
      // Presence should be cleaned up on disconnect
      await waitFor(async () => (await server.presence("board:1")).length === 0).catch(() => {});
      await new Promise((r) => setTimeout(r, 30));
      expect(await server.presence("board:1")).toHaveLength(0);

      // Publish 2 missed events (seq 3 and 4, ring size is 3 -> holds [2, 3, 4])
      await server.publish("board:1", { event: "card.moved", payload: { id: "c1", col: "doing" } });
      await server.publish("board:1", { event: "card.moved", payload: { id: "c1", col: "done" } });

      client1.connect();
      await waitFor(() => events1.length === 4);
      expect(events1.map((e) => e.seq)).toEqual([1, 2, 3, 4]);

      // 4. Resync when gap exceeds ring buffer size (ring size = 3)
      const resyncs: Array<{ topic: string; seq: number }> = [];
      const unsubResync = client1.subscribe("board:1", {
        onResync: (topic, seq) => resyncs.push({ topic, seq }),
      });
      client1.disconnect();
      await new Promise((r) => setTimeout(r, 30));
      // Push 5 events (seq 5..9; ring retains [7, 8, 9], client last saw 4 -> 4 < 7 - 1 => resync!)
      for (let i = 0; i < 5; i += 1) {
        await server.publish("board:1", { event: "burst", payload: { i } });
      }
      client1.connect();
      await waitFor(() => resyncs.length === 1);
      expect(resyncs[0]).toEqual({ topic: "board:1", seq: 9 });

      pres1.leave();
      unsubResync();
      unsub1();
      client1.disconnect();

      // 5. Authenticated connection + private topic + in-band token refresh
      const tokenAda = await createClientToken({
        secret: dev.credentials.signingSecret,
        user: { id: "usr_ada", name: "Ada", email: "ada@example.com" },
        expiresInSeconds: 3600,
      });
      const tokenGrace = await createClientToken({
        secret: dev.credentials.signingSecret,
        user: { id: "usr_grace", name: "Grace" },
        expiresInSeconds: 3600,
      });

      const authEvents: LiveEventMessage[] = [];
      const authClient = createLiveClient({
        url: dev.url,
        project: dev.project,
        publishableKey: dev.credentials.publishableKey,
        token: tokenAda,
        pingIntervalMs: 0,
      });
      const unsubPriv = authClient.subscribe("user:usr_ada:inbox", {
        onEvent: (e) => authEvents.push(e),
      });

      await waitFor(() => authClient.getAuthState().authenticated && authClient.getAuthState().user?.id === "usr_ada");
      await new Promise((r) => setTimeout(r, 40));

      const privPub = await server.publish("user:usr_ada:inbox", {
        event: "msg.new",
        payload: { text: "secret" },
      });
      expect(privPub.delivered).toBe(1);
      await waitFor(() => authEvents.length === 1);
      expect(authEvents[0]!.payload).toEqual({ text: "secret" });

      // In-band refresh to a different user revokes `user:usr_ada:inbox`
      const nextAuth = await authClient.setToken(tokenGrace);
      expect(nextAuth.authenticated).toBe(true);
      expect(nextAuth.user?.id).toBe("usr_grace");

      const afterRevoke = await server.publish("user:usr_ada:inbox", {
        event: "msg.new",
        payload: { text: "should-not-deliver" },
      });
      expect(afterRevoke.delivered).toBe(0);

      unsubPriv();
      authClient.disconnect();

      // 6. Stats endpoint
      const stats = await server.stats();
      expect(stats.projectSlug).toBe("acme-local");
      expect(stats.hub).toBe("global");
    } finally {
      await dev.close();
    }
  });

  test("supports state KV, increment, rateLimit, logs, list, jobs, queues + DLQ, and workflows", async () => {
    const receivedWebhooks: Array<{
      event: string;
      legacyEvent: string;
      headers: Record<string, string | string[] | undefined>;
      sig: string;
      ts: string;
      legacySig: string;
      legacyTs: string;
      rawBody: string;
      parsed: Record<string, unknown>;
    }> = [];
    let failQueueWebhook = true;

    const webhookServer = createServer(async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(c as Buffer);
      const rawBody = Buffer.concat(chunks).toString("utf8");
      const parsed = JSON.parse(rawBody) as Record<string, unknown>;
      receivedWebhooks.push({
        event: String(req.headers["x-andromedus-event"] ?? ""),
        legacyEvent: String(req.headers["x-durango-live-event"] ?? ""),
        headers: req.headers,
        sig: String(req.headers[WEBHOOK_SIGNATURE_HEADER.toLowerCase()] ?? ""),
        ts: String(req.headers[WEBHOOK_TIMESTAMP_HEADER.toLowerCase()] ?? ""),
        legacySig: String(req.headers[LEGACY_WEBHOOK_SIGNATURE_HEADER.toLowerCase()] ?? ""),
        legacyTs: String(req.headers[LEGACY_WEBHOOK_TIMESTAMP_HEADER.toLowerCase()] ?? ""),
        rawBody,
        parsed,
      });
      if (parsed.type === "queue.batch" && failQueueWebhook) {
        res.writeHead(500, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: "boom" }));
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true }));
    });

    const webhookPort = await new Promise<number>((resolve) => {
      webhookServer.listen(0, "127.0.0.1", () => {
        resolve((webhookServer.address() as AddressInfo).port);
      });
    });
    const webhookUrl = `http://127.0.0.1:${webhookPort}/hook`;

    const dev = await startLocalDevServer({
      port: 0,
      project: "features-local",
      dbPath: ":memory:",
      tickIntervalMs: 0,
    });
    const server = createLiveServer({
      url: dev.url,
      project: dev.project,
      secretKey: dev.credentials.secretKey,
    });

    try {
      // --- State KV ---
      expect(await server.state.get("missing")).toBeNull();
      const s1 = await server.state.set("cfg:theme", { dark: true });
      expect(s1.version).toBe(1);
      expect(s1.value).toEqual({ dark: true });
      const s2 = await server.state.set("cfg:theme", { dark: false });
      expect(s2.version).toBe(2);
      expect((await server.state.get("cfg:theme"))?.value).toEqual({ dark: false });

      // Increment
      const inc1 = await server.state.increment("counter:hits", 5);
      const inc2 = await server.state.increment("counter:hits", 2);
      expect(inc1.value).toBe(5);
      expect(inc2.value).toBe(7);

      // List with prefix
      const listed = await server.state.list("cfg:");
      expect(listed.map((e) => e.key)).toEqual(["cfg:theme"]);

      // Delete
      expect(await server.state.delete("cfg:theme")).toEqual({ deleted: true });
      expect(await server.state.delete("cfg:theme")).toEqual({ deleted: false });

      // Rate limit
      const rl1 = await server.state.rateLimit("api:u1", { limit: 2, windowMs: 10_000 });
      const rl2 = await server.state.rateLimit("api:u1", { limit: 2, windowMs: 10_000 });
      const rl3 = await server.state.rateLimit("api:u1", { limit: 2, windowMs: 10_000 });
      expect(rl1.allowed).toBe(true);
      expect(rl1.remaining).toBe(1);
      expect(rl2.allowed).toBe(true);
      expect(rl2.remaining).toBe(0);
      expect(rl3.allowed).toBe(false);

      // Logs
      await server.state.appendLog("audit:1", { action: "a" }, { maxItems: 2 });
      await server.state.appendLog("audit:1", { action: "b" }, { maxItems: 2 });
      await server.state.appendLog("audit:1", { action: "c" }, { maxItems: 2 });
      const logs = await server.state.getLog<{ action: string }>("audit:1");
      expect(logs.map((l) => l.item.action)).toEqual(["b", "c"]);

      // --- Scheduler ---
      const dueJob = await server.scheduler.runAfter(0, "send.digest", { userId: "u1" }, {
        id: "job_due_1",
        webhookUrl,
      });
      expect(dueJob.status).toBe("scheduled");

      const futureJob = await server.scheduler.cron("*/5 * * * *", "cleanup", { dryRun: false }, {
        id: "job_cron_1",
      });
      expect(futureJob.cron).toBe("*/5 * * * *");
      expect((await server.scheduler.get("job_cron_1"))?.name).toBe("cleanup");
      expect((await server.scheduler.list({ status: "scheduled" })).length).toBe(2);

      // Run due job -> delivers signed webhook with both X-Andromedus-* and legacy X-Durango-Live-* headers
      await dev.runDueWork();
      expect((await server.scheduler.get("job_due_1"))?.status).toBe("completed");
      const jobHook = receivedWebhooks.find((w) => w.event === "job.execute");
      expect(jobHook).toBeDefined();
      expect(jobHook!.legacyEvent).toBe("job.execute");
      expect(jobHook!.sig).toBe(jobHook!.legacySig);
      expect(jobHook!.ts).toBe(jobHook!.legacyTs);
      expect(jobHook!.sig.startsWith("v1=")).toBe(true);
      const verified = await verifyWebhookSignature({
        secret: dev.credentials.signingSecret,
        headers: jobHook!.headers,
        rawBody: jobHook!.rawBody,
      });
      expect(verified).toBe(true);
      const verifiedLegacy = await verifyWebhookSignature({
        secret: dev.credentials.signingSecret,
        headers: {
          [LEGACY_WEBHOOK_SIGNATURE_HEADER]: jobHook!.legacySig,
          [LEGACY_WEBHOOK_TIMESTAMP_HEADER]: jobHook!.legacyTs,
        },
        rawBody: jobHook!.rawBody,
      });
      expect(verifiedLegacy).toBe(true);

      // Cancel future job
      expect(await server.scheduler.cancel("job_cron_1")).toEqual({ canceled: true });
      expect((await server.scheduler.get("job_cron_1"))?.status).toBe("canceled");

      // --- Queues & DLQ ---
      const q1 = await server.queues.send("emails", { to: "a@example.com" }, { idempotencyKey: "k1" });
      const q1Dup = await server.queues.send("emails", { to: "a@example.com" }, { idempotencyKey: "k1" });
      expect(q1.deduplicated).toBe(false);
      expect(q1Dup.deduplicated).toBe(true);
      expect(q1Dup.id).toBe(q1.id);

      const batch = await server.queues.sendBatch("emails", [
        { body: { to: "b@example.com" }, delaySeconds: 60 },
        { body: { to: "c@example.com" }, idempotencyKey: "k1" },
      ]);
      expect(batch.deduplicated).toBe(1);
      expect(batch.ids).toHaveLength(2);

      const qStats = await server.queues.stats("emails");
      expect(qStats.pending).toBe(1);
      expect(qStats.delayed).toBe(1);
      expect(qStats.deadLettered).toBe(0);

      // Failing webhook message -> moves to DLQ after maxRetries: 1
      const dlqMsg = await server.queues.send(
        "webhooks",
        { task: "fail-once" },
        { maxRetries: 1, webhookUrl },
      );
      await dev.runDueWork();
      const dlqList = await server.queues.listDeadLetters("webhooks");
      expect(dlqList).toHaveLength(1);
      expect(dlqList[0]!.id).toBe(dlqMsg.id);
      expect(dlqList[0]!.lastError).toContain("HTTP 500");

      // Replay single DLQ message with webhook now succeeding
      failQueueWebhook = false;
      expect(await server.queues.replayDeadLetter("webhooks", dlqMsg.id)).toBe(true);
      expect(await server.queues.listDeadLetters("webhooks")).toHaveLength(0);
      await dev.runDueWork();
      expect((await server.queues.stats("webhooks")).pending).toBe(0);

      // Replay-all & purge on another failing batch
      failQueueWebhook = true;
      await server.queues.sendBatch(
        "webhooks",
        [{ body: { n: 1 } }, { body: { n: 2 } }],
        { maxRetries: 1, webhookUrl },
      );
      await dev.runDueWork();
      expect((await server.queues.listDeadLetters("webhooks")).length).toBe(2);
      expect(await server.queues.purgeDeadLetters("webhooks")).toEqual({ purged: 2 });

      // --- Workflows ---
      const wf = await server.workflows.create("onboarding", {
        id: "wf_user_42",
        params: { email: "ada@example.com" },
      });
      expect(wf.id).toBe("wf_user_42");
      expect(wf.status).toBe("queued");

      const wfDetail = await server.workflows.get("wf_user_42");
      expect(wfDetail?.params).toEqual({ email: "ada@example.com" });
      expect(wfDetail?.steps).toEqual([]);

      expect(await server.workflows.sendEvent("wf_user_42", { type: "email.verified", payload: { ok: true } })).toEqual({
        accepted: true,
      });

      const paused = await server.workflows.pause("wf_user_42");
      expect(paused.status).toBe("paused");

      const resumed = await server.workflows.resume("wf_user_42");
      expect(resumed.status).toBe("queued");

      const terminated = await server.workflows.terminate("wf_user_42");
      expect(terminated.status).toBe("terminated");
      expect(terminated.completedAt).toBeNumber();

      // Events rejected after termination
      expect(await server.workflows.sendEvent("wf_user_42", { type: "late" })).toEqual({ accepted: false });
    } finally {
      await dev.close();
      await new Promise<void>((resolve) => webhookServer.close(() => resolve()));
    }
  });

  test("persists state & credentials across server restarts for both SQLite and JSON backends", async () => {
    for (const backend of ["sqlite", "json"] as const) {
      const dir = mkdtempSync(join(tmpdir(), `andromedus-persist-${backend}-`));
      try {
        const s1 = await startLocalDevServer({
          cwd: dir,
          port: 0,
          project: "persist-app",
          storageBackend: backend,
          tickIntervalMs: 0,
        });
        const api1 = createLiveServer({
          url: s1.url,
          project: s1.project,
          secretKey: s1.credentials.secretKey,
        });
        await api1.state.set("greeting", { hello: backend });
        await api1.publish("news", { event: "post.created", payload: { id: 1 } });
        const savedCreds = { ...s1.credentials };
        expect(savedCreds.publishableKey.startsWith("and_pub_local_")).toBe(true);
        expect(savedCreds.secretKey.startsWith("and_sec_local_")).toBe(true);
        expect(savedCreds.signingSecret.startsWith("and_jwt_local_")).toBe(true);
        await s1.close();

        // Restart against the same cwd/db
        const s2 = await startLocalDevServer({
          cwd: dir,
          port: 0,
          storageBackend: backend,
          tickIntervalMs: 0,
        });
        expect(s2.credentials.publishableKey).toBe(savedCreds.publishableKey);
        expect(s2.credentials.secretKey).toBe(savedCreds.secretKey);
        expect(s2.credentials.signingSecret).toBe(savedCreds.signingSecret);

        const api2 = createLiveServer({
          url: s2.url,
          project: s2.project,
          secretKey: s2.credentials.secretKey,
        });
        const entry = await api2.state.get<{ hello: string }>("greeting");
        expect(entry?.value).toEqual({ hello: backend });
        const nextPub = await api2.publish("news", { event: "post.created", payload: { id: 2 } });
        expect(nextPub.seq).toBe(2);
        await s2.close();
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    }
  });

  test("automatically falls back to next available port unless strictPort is enabled", async () => {
    const s1 = await startLocalDevServer({ port: 0, dbPath: ":memory:", tickIntervalMs: 0 });
    try {
      const s2 = await startLocalDevServer({ port: s1.port, dbPath: ":memory:", tickIntervalMs: 0 });
      try {
        expect(s2.port).toBeGreaterThan(s1.port);
      } finally {
        await s2.close();
      }

      await expect(
        startLocalDevServer({ port: s1.port, strictPort: true, dbPath: ":memory:", tickIntervalMs: 0 }),
      ).rejects.toThrow();
    } finally {
      await s1.close();
    }
  });

  test("enforces expectedVersion CAS and resets expired TTL rows to version 1 for both SQLite and JSON backends", async () => {
    for (const backend of ["sqlite", "json"] as const) {
      const dir = mkdtempSync(join(tmpdir(), `andromedus-cas-${backend}-`));
      try {
        const dev = await startLocalDevServer({
          cwd: dir,
          port: 0,
          project: "cas-app",
          storageBackend: backend,
          tickIntervalMs: 0,
        });
        const api = createLiveServer({
          url: dev.url,
          project: dev.project,
          secretKey: dev.credentials.secretKey,
        });

        try {
          // 1. expectedVersion: 0 creates when absent at version 1
          const v1 = await api.state.set("cas:doc", { rev: "a" }, { expectedVersion: 0 });
          expect(v1.version).toBe(1);
          expect(v1.value).toEqual({ rev: "a" });

          // 2. expectedVersion: 0 fails with 409 conflict when active row exists
          try {
            await api.state.set("cas:doc", { rev: "dup" }, { expectedVersion: 0 });
            throw new Error("Expected 409 conflict");
          } catch (err) {
            expect(err).toBeInstanceOf(DurangoLiveError);
            expect((err as DurangoLiveError).code).toBe("conflict");
            expect((err as DurangoLiveError).status).toBe(409);
          }

          // 3. expectedVersion: 1 matches and updates to version 2
          const v2 = await api.state.set("cas:doc", { rev: "b" }, { expectedVersion: 1 });
          expect(v2.version).toBe(2);
          expect(v2.value).toEqual({ rev: "b" });

          // 4. Stale expectedVersion: 1 fails with 409 conflict and leaves value intact
          try {
            await api.state.set("cas:doc", { rev: "stale" }, { expectedVersion: 1 });
            throw new Error("Expected 409 conflict");
          } catch (err) {
            expect(err).toBeInstanceOf(DurangoLiveError);
            expect((err as DurangoLiveError).code).toBe("conflict");
            expect((err as DurangoLiveError).status).toBe(409);
          }
          expect((await api.state.get("cas:doc"))?.value).toEqual({ rev: "b" });

          // 5. expectedVersion > 0 on missing key throws 409 conflict
          try {
            await api.state.set("cas:missing", { x: 1 }, { expectedVersion: 1 });
            throw new Error("Expected 409 conflict");
          } catch (err) {
            expect(err).toBeInstanceOf(DurangoLiveError);
            expect((err as DurangoLiveError).code).toBe("conflict");
            expect((err as DurangoLiveError).status).toBe(409);
          }

          // 6. Invalid expectedVersion returns 400 invalid
          try {
            await api.state.set("cas:doc", { rev: "bad" }, { expectedVersion: -1 });
            throw new Error("Expected 400 invalid");
          } catch (err) {
            expect(err).toBeInstanceOf(DurangoLiveError);
            expect((err as DurangoLiveError).code).toBe("invalid");
            expect((err as DurangoLiveError).status).toBe(400);
          }

          // 7. Expired TTL row counts as absent -> expectedVersion: 0 succeeds at version 1
          const ttl1 = await api.state.set("cas:ttl", { step: 1 }, { ttlMs: 25 });
          expect(ttl1.version).toBe(1);
          const ttl2 = await api.state.set("cas:ttl", { step: 2 }, { expectedVersion: 1, ttlMs: 25 });
          expect(ttl2.version).toBe(2);

          await new Promise((r) => setTimeout(r, 45));

          const recreated = await api.state.set("cas:ttl", { step: 3 }, { expectedVersion: 0 });
          expect(recreated.version).toBe(1);
          expect(recreated.value).toEqual({ step: 3 });

          // 8. Overwriting an expired TTL row without expectedVersion also resets version to 1
          const exp1 = await api.state.set("cas:ttl2", { n: 1 }, { ttlMs: 25 });
          const exp2 = await api.state.set("cas:ttl2", { n: 2 }, { ttlMs: 25 });
          expect(exp1.version).toBe(1);
          expect(exp2.version).toBe(2);

          await new Promise((r) => setTimeout(r, 45));

          const resetRow = await api.state.set("cas:ttl2", { n: 3 });
          expect(resetRow.version).toBe(1);
          expect(resetRow.value).toEqual({ n: 3 });
        } finally {
          await dev.close();
        }
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    }
  });

  test("accepts both X-Andromedus-* and legacy X-Durango-* auth headers and preserves existing .andromedus/local.json keys", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-compat-"));
    try {
      // Pre-populate legacy keys in .andromedus/local.json to verify clean loading
      mkdirSync(join(dir, ".andromedus"), { recursive: true });
      writeFileSync(
        join(dir, ".andromedus", "local.json"),
        JSON.stringify({
          project: "legacy-local",
          projectId: "local_legacy-local",
          publishableKey: ["dl", "pub", "local", "legacy123"].join("_"),
          secretKey: ["dl", "sec", "local", "legacy456"].join("_"),
          signingSecret: ["and", "jwt", "local", "legacy789"].join("_"),
          createdAt: "2026-01-01T00:00:00.000Z",
        }),
        "utf8",
      );

      const dev = await startLocalDevServer({
        cwd: dir,
        port: 0,
        dbPath: ":memory:",
        persistCredentials: true,
        tickIntervalMs: 0,
      });

      try {
        expect(existsSync(join(dir, ".andromedus", "local.json"))).toBe(true);
        expect(dev.credentials.publishableKey).toBe("dl_pub_local_legacy123");
        expect(dev.credentials.secretKey).toBe("dl_sec_local_legacy456");

        // HTTP API accepts X-Andromedus-Key
        const resNew = await fetch(`${dev.url}/v1/projects/${dev.project}/stats`, {
          headers: { "X-Andromedus-Key": dev.credentials.secretKey },
        });
        expect(resNew.status).toBe(200);

        // HTTP API accepts legacy X-Durango-Live-Key
        const resLegacy = await fetch(`${dev.url}/v1/projects/${dev.project}/stats`, {
          headers: { "X-Durango-Live-Key": dev.credentials.secretKey },
        });
        expect(resLegacy.status).toBe(200);

        // Bun's global WebSocket takes `{ protocols, headers }` as the 2nd arg (ignoring the 3rd arg).
        const HeaderForwardingWebSocket = class {
          constructor(url: string, protocols?: string | string[], opts?: { headers?: Record<string, string> }) {
            if (opts?.headers) {
              return new (globalThis.WebSocket as any)(url, {
                ...(protocols ? { protocols } : {}),
                headers: opts.headers,
              });
            }
            return new (globalThis.WebSocket as any)(url, protocols);
          }
        } as unknown as WebSocketConstructor;

        // WebSocket upgrade accepts X-Andromedus-Publishable-Key and rejects invalid ones
        const wsNew = createLiveClient({
          url: dev.url,
          project: dev.project,
          authTransport: "header",
          headers: { "X-Andromedus-Publishable-Key": dev.credentials.publishableKey },
          WebSocket: HeaderForwardingWebSocket,
          pingIntervalMs: 0,
        });
        wsNew.connect();
        await waitFor(() => wsNew.getStatus() === "connected");
        wsNew.disconnect();

        // WebSocket upgrade accepts legacy X-Durango-Publishable-Key
        const wsLegacy = createLiveClient({
          url: dev.url,
          project: dev.project,
          authTransport: "header",
          headers: { "X-Durango-Publishable-Key": dev.credentials.publishableKey },
          WebSocket: HeaderForwardingWebSocket,
          pingIntervalMs: 0,
        });
        wsLegacy.connect();
        await waitFor(() => wsLegacy.getStatus() === "connected");
        wsLegacy.disconnect();

        // Sanity check AndromedusError identity
        expect(AndromedusError).toBe(DurangoLiveError);
      } finally {
        await dev.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("Phase 2 E2E: backend functions, HTTP actions, WS __fn:table invalidation, rollback, admin routes, and hot reload", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-phase2-e2e-"));
    try {
      const fnDir = join(dir, "andromedus");
      mkdirSync(fnDir, { recursive: true });

      writeFileSync(
        join(fnDir, "schema.ts"),
        `import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  tasks: defineTable({
    title: v.string(),
    done: v.boolean(),
    roomId: v.string(),
    createdBy: v.optional(v.string()),
  }).index("by_room", ["roomId"]),
});
`,
      );

      writeFileSync(
        join(fnDir, "tasks.ts"),
        `import { v } from "andromedus/values";
import { action, internalMutation, mutation, query } from "./_generated/server";
import { internal } from "./_generated/api";

export const list = query({
  args: { roomId: v.string() },
  handler: async (ctx, { roomId }) => {
    return ctx.db
      .query("tasks")
      .withIndex("by_room", (q) => q.eq("roomId", roomId))
      .order("asc", "_creationTime")
      .collect();
  },
});

export const version = query({
  args: {},
  handler: async () => "v1",
});

export const create = mutation({
  args: { title: v.string(), roomId: v.string(), fail: v.optional(v.boolean()) },
  handler: async (ctx, { title, roomId, fail }) => {
    const user = ctx.auth.getUser();
    const id = await ctx.db.insert("tasks", {
      title,
      done: false,
      roomId,
      ...(user ? { createdBy: user.id } : {}),
    });
    await ctx.live.publish("room:" + roomId, { event: "task.added", payload: { id, title } });
    if (fail) {
      throw new Error("rollback_requested");
    }
    return id;
  },
});

export const markAllDoneInternal = internalMutation({
  args: { roomId: v.string() },
  handler: async (ctx, { roomId }) => {
    const rows = await ctx.db
      .query("tasks")
      .withIndex("by_room", (q) => q.eq("roomId", roomId))
      .collect();
    for (const row of rows) {
      await ctx.db.patch("tasks", row._id, { done: true });
    }
    return rows.length;
  },
});

export const completeRoom = action({
  args: { roomId: v.string() },
  handler: async (ctx, { roomId }) => {
    const count = await ctx.runMutation(internal.tasks.markAllDoneInternal, { roomId });
    return { completed: count };
  },
});
`,
      );

      writeFileSync(
        join(fnDir, "http.ts"),
        `import { httpAction, httpRouter } from "andromedus/server";
import { api } from "./_generated/api";

const http = httpRouter();

http.route({
  path: "/rooms/:roomId/tasks",
  method: "GET",
  handler: httpAction(async (ctx) => {
    const tasks = await ctx.runQuery(api.tasks.list, { roomId: ctx.params.roomId! });
    return new Response(JSON.stringify({ roomId: ctx.params.roomId, tasks }), {
      status: 200,
      headers: { "content-type": "application/json", "x-custom": "andromedus-http" },
    });
  }),
});

http.route({
  path: "/webhooks/echo",
  method: "POST",
  handler: httpAction(async (_ctx, req) => {
    const text = await req.text();
    return new Response(JSON.stringify({ echo: text, header: req.headers.get("x-hook-id") }), {
      status: 201,
      headers: { "content-type": "application/json" },
    });
  }),
});

export default http;
`,
      );

      const cg = runCodegen(fnDir);
      expect(cg.hasSchema).toBe(true);
      expect(cg.moduleCount).toBe(1);

      const reloads: string[] = [];
      const dev = await startLocalDevServer({
        cwd: dir,
        port: 0,
        project: "phase2-app",
        dbPath: ":memory:",
        persistCredentials: false,
        tickIntervalMs: 0,
        watchFunctions: true,
        onFunctionsReload: (info) => reloads.push(...info.changedFiles),
      });

      const base = `${dev.url}/v1/projects/${dev.project}`;
      const pubHeaders = {
        "content-type": "application/json",
        "x-andromedus-publishable-key": dev.credentials.publishableKey,
      };
      const secHeaders = {
        "content-type": "application/json",
        authorization: `Bearer ${dev.credentials.secretKey}`,
      };

      // Subscribe WS client to `__fn:table:tasks`, `room:general`, and `__fn:reload`
      const tableEvents: LiveEventMessage[] = [];
      const roomEvents: LiveEventMessage[] = [];
      const reloadEvents: LiveEventMessage[] = [];

      const wsClient = createLiveClient({
        url: dev.url,
        project: dev.project,
        publishableKey: dev.credentials.publishableKey,
        pingIntervalMs: 0,
      });
      const unsubTable = wsClient.subscribe("__fn:table:tasks", {
        onEvent: (e) => tableEvents.push(e),
      });
      const unsubRoom = wsClient.subscribe("room:general", {
        onEvent: (e) => roomEvents.push(e),
      });
      const unsubReload = wsClient.subscribe("__fn:reload", {
        onEvent: (e) => reloadEvents.push(e),
      });

      try {
        expect(dev.backend).not.toBeNull();
        await waitFor(() => wsClient.getStatus() === "connected");
        // Small settle delay for all 3 subscriptions to register on server
        await new Promise((r) => setTimeout(r, 40));

        // 1. Authenticated user calls /fn/mutation -> inserts row + emits WS invalidation & room event
        const userToken = await createClientToken({
          secret: dev.credentials.signingSecret,
          user: { id: "usr_ada", name: "Ada" },
          expiresInSeconds: 3600,
        });
        const mutRes = await fetch(`${base}/fn/mutation`, {
          method: "POST",
          headers: { ...pubHeaders, authorization: `Bearer ${userToken}` },
          body: JSON.stringify({ path: "tasks:create", args: { title: "Ship Phase 2", roomId: "general" } }),
        });
        expect(mutRes.status).toBe(200);
        const mutBody = (await mutRes.json()) as { value: string; invalidatedTables: string[] };
        expect(typeof mutBody.value).toBe("string");
        expect(mutBody.invalidatedTables).toEqual(["tasks"]);

        await waitFor(() => tableEvents.length === 1 && roomEvents.length === 1);
        expect(tableEvents[0]!.kind).toBe("invalidate");
        expect(tableEvents[0]!.topic).toBe("__fn:table:tasks");
        expect(roomEvents[0]!.event).toBe("task.added");

        // 2. /fn/query returns inserted row and read tables
        const queryRes = await fetch(`${base}/fn/query`, {
          method: "POST",
          headers: pubHeaders,
          body: JSON.stringify({ path: "tasks:list", args: { roomId: "general" } }),
        });
        expect(queryRes.status).toBe(200);
        const queryBody = (await queryRes.json()) as {
          value: Array<{ _id: string; title: string; done: boolean; createdBy?: string }>;
          tables: string[];
        };
        expect(queryBody.tables).toEqual(["tasks"]);
        expect(queryBody.value).toHaveLength(1);
        expect(queryBody.value[0]!.title).toBe("Ship Phase 2");
        expect(queryBody.value[0]!.done).toBe(false);
        expect(queryBody.value[0]!.createdBy).toBe("usr_ada");

        // 3. Thrown mutation rolls back DB AND emits ZERO WS broadcasts
        const failRes = await fetch(`${base}/fn/mutation`, {
          method: "POST",
          headers: pubHeaders,
          body: JSON.stringify({ path: "tasks:create", args: { title: "Ghost Task", roomId: "general", fail: true } }),
        });
        expect(failRes.status).toBe(500);

        await new Promise((r) => setTimeout(r, 60));
        expect(tableEvents).toHaveLength(1);
        expect(roomEvents).toHaveLength(1);

        const afterFailRes = await fetch(`${base}/fn/query`, {
          method: "POST",
          headers: pubHeaders,
          body: JSON.stringify({ path: "tasks:list", args: { roomId: "general" } }),
        });
        const afterFailBody = (await afterFailRes.json()) as { value: unknown[] };
        expect(afterFailBody.value).toHaveLength(1);

        // 4. Internal mutation blocked for publishable key, allowed for action & secret key
        const blockedRes = await fetch(`${base}/fn/mutation`, {
          method: "POST",
          headers: pubHeaders,
          body: JSON.stringify({ path: "tasks:markAllDoneInternal", args: { roomId: "general" } }),
        });
        expect(blockedRes.status).toBe(403);

        const actionRes = await fetch(`${base}/fn/action`, {
          method: "POST",
          headers: pubHeaders,
          body: JSON.stringify({ path: "tasks:completeRoom", args: { roomId: "general" } }),
        });
        expect(actionRes.status).toBe(200);
        expect(await actionRes.json()).toEqual({ value: { completed: 1 } });

        await waitFor(() => tableEvents.length === 2);

        // 5. Public HTTP actions (/http/*)
        const httpGetRes = await fetch(`${base}/http/rooms/general/tasks`);
        expect(httpGetRes.status).toBe(200);
        expect(httpGetRes.headers.get("x-custom")).toBe("andromedus-http");
        const httpGetBody = (await httpGetRes.json()) as { roomId: string; tasks: Array<{ done: boolean }> };
        expect(httpGetBody.roomId).toBe("general");
        expect(httpGetBody.tasks[0]!.done).toBe(true);

        const httpPostRes = await fetch(`${base}/http/webhooks/echo`, {
          method: "POST",
          headers: { "x-hook-id": "hk_99" },
          body: "raw-webhook-body",
        });
        expect(httpPostRes.status).toBe(201);
        expect(await httpPostRes.json()).toEqual({ echo: "raw-webhook-body", header: "hk_99" });

        // 6. Secret-key admin endpoints: /fn/manifest, /fn/logs, /schema, /db/query, /db/mutate, /export
        const manifestRes = await fetch(`${base}/fn/manifest`, { headers: secHeaders });
        expect(manifestRes.status).toBe(200);
        const manifest = (await manifestRes.json()) as {
          tables: string[];
          queries: Array<{ path: string }>;
          httpRoutes: Array<{ path?: string }>;
        };
        expect(manifest.tables).toEqual(["tasks"]);
        expect(manifest.queries.map((q) => q.path)).toContain("tasks:list");
        expect(manifest.httpRoutes).toHaveLength(2);

        const logsRes = await fetch(`${base}/fn/logs?errors=true`, { headers: secHeaders });
        expect(logsRes.status).toBe(200);
        const logsBody = (await logsRes.json()) as { logs: Array<{ path: string; ok: boolean }> };
        expect(logsBody.logs.some((l) => l.path === "tasks:create" && !l.ok)).toBe(true);

        const schemaRes = await fetch(`${base}/schema`, { headers: secHeaders });
        expect(schemaRes.status).toBe(200);
        const schemaBody = (await schemaRes.json()) as { version: number; tables: Array<{ name: string; rowCount: number }> };
        expect(schemaBody.version).toBe(1);
        expect(schemaBody.tables).toEqual([{ name: "tasks", rowCount: 1 }]);

        const sqlQueryRes = await fetch(`${base}/db/query`, {
          method: "POST",
          headers: secHeaders,
          body: JSON.stringify({ sql: "SELECT title, done FROM tasks WHERE roomId = ?", params: ["general"] }),
        });
        expect(sqlQueryRes.status).toBe(200);
        expect(await sqlQueryRes.json()).toEqual({
          rows: [{ title: "Ship Phase 2", done: true }],
          tables: ["tasks"],
        });

        const sqlMutateRes = await fetch(`${base}/db/mutate`, {
          method: "POST",
          headers: secHeaders,
          body: JSON.stringify({ sql: "UPDATE tasks SET title = ? WHERE roomId = ?", params: ["Shipped!", "general"] }),
        });
        expect(sqlMutateRes.status).toBe(200);
        const sqlMutateBody = (await sqlMutateRes.json()) as { changes: number; mutatedTables: string[] };
        expect(sqlMutateBody.changes).toBe(1);
        expect(sqlMutateBody.mutatedTables).toEqual(["tasks"]);
        await waitFor(() => tableEvents.length === 3);

        const exportRes = await fetch(`${base}/export`, { headers: secHeaders });
        expect(exportRes.status).toBe(200);
        const exportBody = (await exportRes.json()) as { tables: Record<string, Array<{ title: string }>> };
        expect(exportBody.tables.tasks?.[0]?.title).toBe("Shipped!");

        // 7. Hot-reload: edit tasks.ts and verify new query result + __fn:reload WS broadcast
        const v1Res = await fetch(`${base}/fn/query`, {
          method: "POST",
          headers: pubHeaders,
          body: JSON.stringify({ path: "tasks:version", args: {} }),
        });
        expect((await v1Res.json() as { value: string }).value).toBe("v1");

        const updatedTasks = `import { v } from "andromedus/values";
import { mutation, query } from "./_generated/server";

export const list = query({
  args: { roomId: v.string() },
  handler: async (ctx, { roomId }) => ctx.db.query("tasks").withIndex("by_room", (q) => q.eq("roomId", roomId)).collect(),
});

export const version = query({
  args: {},
  handler: async () => "v2-hot-reloaded",
});

export const create = mutation({
  args: { title: v.string(), roomId: v.string() },
  handler: async (ctx, { title, roomId }) => ctx.db.insert("tasks", { title, done: false, roomId }),
});
`;
        // Allow the OS watcher to attach before the single edit on busy runners.
        await new Promise((resolve) => setTimeout(resolve, 120));
        writeFileSync(join(fnDir, "tasks.ts"), updatedTasks);

        // Allow for batched filesystem events and wait for the edit, not a startup reload.
        await waitFor(() => reloads.includes("tasks.ts") && reloadEvents.some(e =>
          (e.payload as { changedFiles: string[] }).changedFiles.includes("tasks.ts")
        ), 15_000);
        expect(reloadEvents[0]!.topic).toBe("__fn:reload");
        expect(reloadEvents[0]!.event).toBe("functions.reloaded");

        const v2Res = await fetch(`${base}/fn/query`, {
          method: "POST",
          headers: pubHeaders,
          body: JSON.stringify({ path: "tasks:version", args: {} }),
        });
        expect((await v2Res.json() as { value: string }).value).toBe("v2-hot-reloaded");
      } finally {
        unsubTable();
        unsubRoom();
        unsubReload();
        wsClient.disconnect();
        await dev.close();
        expect(existsSync(join(dir, ".andromedus", ".build"))).toBe(false);
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, 20_000);

  test("Phase 3 E2E: fine-grained row.diff over WS, room isolation, /cdc/ingest dedup, /cdc/status, and /db/mutate changes", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-dev-phase3-"));
    try {
      const fnDir = join(dir, "andromedus");
      mkdirSync(fnDir, { recursive: true });

      writeFileSync(
        join(fnDir, "schema.ts"),
        `import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  tasks: defineTable({
    title: v.string(),
    done: v.boolean(),
    roomId: v.string(),
  }).index("by_room", ["roomId"]),
});
`,
      );

      writeFileSync(
        join(fnDir, "tasks.ts"),
        `import { v } from "andromedus/values";
import { mutation, query } from "./_generated/server";

export const listByRoom = query({
  args: { roomId: v.string() },
  handler: async (ctx, { roomId }) =>
    ctx.db
      .query("tasks")
      .withIndex("by_room", (q) => q.eq("roomId", roomId))
      .order("asc", "_creationTime")
      .collect(),
});

export const titlesByRoom = query({
  args: { roomId: v.string() },
  handler: async (ctx, { roomId }) => {
    const rows = await ctx.db
      .query("tasks")
      .withIndex("by_room", (q) => q.eq("roomId", roomId))
      .collect();
    return rows.map((r) => r.title);
  },
});

export const create = mutation({
  args: { title: v.string(), roomId: v.string(), fail: v.optional(v.boolean()) },
  handler: async (ctx, { title, roomId, fail }) => {
    const id = await ctx.db.insert("tasks", { title, done: false, roomId });
    if (fail) throw new Error("boom_rollback");
    return id;
  },
});

export const moveRoom = mutation({
  args: { id: v.string(), roomId: v.string() },
  handler: async (ctx, { id, roomId }) => {
    await ctx.db.patch("tasks", id, { roomId });
  },
});
`,
      );

      runCodegen(fnDir);

      const dev = await startLocalDevServer({
        cwd: dir,
        port: 0,
        project: "phase3-app",
        dbPath: ":memory:",
        persistCredentials: false,
        tickIntervalMs: 0,
      });

      const base = `${dev.url}/v1/projects/${dev.project}`;
      const pubHeaders = {
        "content-type": "application/json",
        "x-andromedus-publishable-key": dev.credentials.publishableKey,
      };
      const secHeaders = {
        "content-type": "application/json",
        authorization: `Bearer ${dev.credentials.secretKey}`,
      };

      const wsClient = createLiveClient({
        url: dev.url,
        project: dev.project,
        publishableKey: dev.credentials.publishableKey,
        pingIntervalMs: 0,
      });

      try {
        // 1. Run /fn/query for Room A, Room B, and transformed Room B titles
        const qARes = await fetch(`${base}/fn/query`, {
          method: "POST",
          headers: pubHeaders,
          body: JSON.stringify({ path: "tasks:listByRoom", args: { roomId: "room-a" } }),
        });
        expect(qARes.status).toBe(200);
        const qA = (await qARes.json()) as {
          value: unknown[];
          tables: string[];
          reactivity: QueryReactivitySpec;
        };
        expect(qA.reactivity.startSeq).toBe(0);
        expect(qA.reactivity.mode).toBe("row_list");
        expect(qA.reactivity.table).toBe("tasks");
        expect(qA.reactivity.subscriptionTopic.startsWith("__fn:sub:")).toBe(true);

        const qBRes = await fetch(`${base}/fn/query`, {
          method: "POST",
          headers: pubHeaders,
          body: JSON.stringify({ path: "tasks:listByRoom", args: { roomId: "room-b" } }),
        });
        const qB = (await qBRes.json()) as {
          value: unknown[];
          tables: string[];
          reactivity: QueryReactivitySpec;
        };
        expect(qB.reactivity.mode).toBe("row_list");

        const qTitlesBRes = await fetch(`${base}/fn/query`, {
          method: "POST",
          headers: pubHeaders,
          body: JSON.stringify({ path: "tasks:titlesByRoom", args: { roomId: "room-b" } }),
        });
        const qTitlesB = (await qTitlesBRes.json()) as {
          value: string[];
          reactivity: QueryReactivitySpec;
        };
        expect(qTitlesB.reactivity.mode).toBe("invalidate");

        // Subscribe WS to Room A, Room B, and Room B transformed subscription topics
        const roomAEvents: LiveEventMessage[] = [];
        const roomBEvents: LiveEventMessage[] = [];
        const titlesBEvents: LiveEventMessage[] = [];
        const unsubA = wsClient.subscribe(qA.reactivity.subscriptionTopic, {
          onEvent: (e) => roomAEvents.push(e),
        });
        const unsubB = wsClient.subscribe(qB.reactivity.subscriptionTopic, {
          onEvent: (e) => roomBEvents.push(e),
        });
        const unsubTitlesB = wsClient.subscribe(qTitlesB.reactivity.subscriptionTopic, {
          onEvent: (e) => titlesBEvents.push(e),
        });

        await waitFor(() => wsClient.getStatus() === "connected");
        await new Promise((r) => setTimeout(r, 40));

        try {
          // 2. Mutate Room A -> ONLY Room A receives row.diff delta; Room B gets ZERO messages
          const mut1Res = await fetch(`${base}/fn/mutation`, {
            method: "POST",
            headers: pubHeaders,
            body: JSON.stringify({
              path: "tasks:create",
              args: { title: "Room A Only", roomId: "room-a" },
            }),
          });
          expect(mut1Res.status).toBe(200);
          const mut1 = (await mut1Res.json()) as {
            value: string;
            invalidatedTables: string[];
            commitSeq: number;
            deltaCount: number;
            invalidationCount: number;
          };
          expect(mut1.commitSeq).toBe(1);
          expect(mut1.deltaCount).toBe(1);
          expect(mut1.invalidationCount).toBe(0);

          await waitFor(() => roomAEvents.length === 1);
          await new Promise((r) => setTimeout(r, 40));
          expect(roomBEvents).toHaveLength(0);
          expect(titlesBEvents).toHaveLength(0);
          expect(roomAEvents[0]!.event).toBe(ROW_DIFF_EVENT);
          const payload1 = roomAEvents[0]!.payload as RowDiffPayload;
          expect(payload1.ops).toHaveLength(1);
          expect(payload1.ops[0]!.op).toBe("upsert");

          // Another tab fetched before the first write but didn't connect until afterwards.
          const late = createLiveClient({
            url: dev.url, project: dev.project, publishableKey: dev.credentials.publishableKey,
            pingIntervalMs: 0, shardKey: "late-reader",
          });
          try {
            const missed: LiveEventMessage[] = [];
            late.subscribe(qA.reactivity.subscriptionTopic, {
              since: qA.reactivity.startSeq,
              onEvent: event => missed.push(event),
            });
            await waitFor(() => missed.length === 1);
            expect(missed[0]!.seq).toBe(roomAEvents[0]!.seq);
          } finally {
            late.disconnect();
          }

          // 3. Move task from Room A to Room B -> Room A gets remove, Room B gets upsert, titlesB gets invalidate
          const moveRes = await fetch(`${base}/fn/mutation`, {
            method: "POST",
            headers: pubHeaders,
            body: JSON.stringify({
              path: "tasks:moveRoom",
              args: { id: mut1.value, roomId: "room-b" },
            }),
          });
          expect(moveRes.status).toBe(200);
          await waitFor(
            () => roomAEvents.length === 2 && roomBEvents.length === 1 && titlesBEvents.length === 1,
          );
          expect((roomAEvents[1]!.payload as RowDiffPayload).ops).toEqual([
            { op: "remove", id: mut1.value },
          ]);
          expect((roomBEvents[0]!.payload as RowDiffPayload).ops[0]!.op).toBe("upsert");
          expect(titlesBEvents[0]!.kind).toBe("invalidate");

          // 4. Rolled-back mutation leaves latestSeq untouched and emits ZERO WS events
          const failRes = await fetch(`${base}/fn/mutation`, {
            method: "POST",
            headers: pubHeaders,
            body: JSON.stringify({
              path: "tasks:create",
              args: { title: "Ghost", roomId: "room-a", fail: true },
            }),
          });
          expect(failRes.status).toBe(500);
          await new Promise((r) => setTimeout(r, 50));
          expect(roomAEvents).toHaveLength(2);

          // 5. POST /cdc/ingest with idempotencyKey + deduplication
          const cdcPayload = {
            source: "pg-logical",
            cursor: "0/1A2B3C",
            idempotencyKey: "pg-batch-42",
            changes: [
              {
                table: "tasks",
                op: "insert",
                id: "pg_task_1",
                before: null,
                after: {
                  _id: "pg_task_1",
                  _creationTime: Date.now(),
                  title: "From External PG",
                  done: false,
                  roomId: "room-a",
                },
                ts: Date.now(),
              },
            ],
          };
          const cdc1Res = await fetch(`${base}/cdc/ingest`, {
            method: "POST",
            headers: secHeaders,
            body: JSON.stringify(cdcPayload),
          });
          expect(cdc1Res.status).toBe(200);
          const cdc1 = (await cdc1Res.json()) as {
            accepted: number;
            deduplicated: boolean;
            commitSeq: number;
            matchedSubscriptions: number;
            deltaCount: number;
            invalidationCount: number;
          };
          expect(cdc1.accepted).toBe(1);
          expect(cdc1.deduplicated).toBe(false);
          expect(cdc1.commitSeq).toBe(3);
          expect(cdc1.deltaCount).toBe(1);

          await waitFor(() => roomAEvents.length === 3);
          expect((roomAEvents[2]!.payload as RowDiffPayload).ops[0]!.id).toBe("pg_task_1");

          // Re-sending identical idempotencyKey deduplicates with zero duplicate WS events
          const cdc2Res = await fetch(`${base}/cdc/ingest`, {
            method: "POST",
            headers: secHeaders,
            body: JSON.stringify(cdcPayload),
          });
          expect(cdc2Res.status).toBe(200);
          const cdc2 = (await cdc2Res.json()) as {
            accepted: number;
            deduplicated: boolean;
            commitSeq: number;
            deltaCount: number;
          };
          expect(cdc2.accepted).toBe(0);
          expect(cdc2.deduplicated).toBe(true);
          expect(cdc2.commitSeq).toBe(3);
          expect(cdc2.deltaCount).toBe(0);
          await new Promise((r) => setTimeout(r, 40));
          expect(roomAEvents).toHaveLength(3);

          // 6. GET /cdc/status & GET /reactivity/stats
          const statusRes = await fetch(`${base}/cdc/status`, { headers: secHeaders });
          expect(statusRes.status).toBe(200);
          const statusBody = (await statusRes.json()) as {
            latestSeq: number;
            cursors: Array<{
              source: string;
              cursor: string | null;
              lastIdempotencyKey: string | null;
              lastSeq: number;
            }>;
            reactivity: ReactivityEngineStats;
          };
          expect(statusBody.latestSeq).toBe(3);
          const pgCursor = statusBody.cursors.find((c) => c.source === "pg-logical");
          expect(pgCursor?.cursor).toBe("0/1A2B3C");
          expect(pgCursor?.lastIdempotencyKey).toBe("pg-batch-42");
          expect(pgCursor?.lastSeq).toBe(3);
          expect(statusBody.reactivity.activeSubscriptions).toBe(3);

          const statsRes = await fetch(`${base}/reactivity/stats`, { headers: secHeaders });
          expect(statsRes.status).toBe(200);
          const statsBody = (await statsRes.json()) as ReactivityEngineStats;
          expect(statsBody.activeSubscriptions).toBe(3);
          expect(statsBody.totalDeltasPushed).toBeGreaterThanOrEqual(4);

          // 7. POST /db/mutate with optional RowChange[] dispatches targeted row.diff over WS
          const dbMutRes = await fetch(`${base}/db/mutate`, {
            method: "POST",
            headers: secHeaders,
            body: JSON.stringify({
              sql: "UPDATE tasks SET title = ? WHERE _id = ?",
              params: ["SQL Mutated Title", mut1.value],
              changes: [
                {
                  table: "tasks",
                  op: "update",
                  id: mut1.value,
                  before: { _id: mut1.value, title: "Room A Only", done: false, roomId: "room-b" },
                  after: { _id: mut1.value, title: "SQL Mutated Title", done: false, roomId: "room-b" },
                  ts: Date.now(),
                },
              ],
            }),
          });
          expect(dbMutRes.status).toBe(200);
          const dbMutBody = (await dbMutRes.json()) as {
            changes: number;
            commitSeq: number;
            deltaCount: number;
            invalidationCount: number;
          };
          expect(dbMutBody.changes).toBe(1);
          expect(dbMutBody.commitSeq).toBe(4);
          expect(dbMutBody.deltaCount).toBe(1);
          await waitFor(() => roomBEvents.length === 2);
          expect(roomBEvents[1]!.event).toBe(ROW_DIFF_EVENT);
        } finally {
          unsubA();
          unsubB();
          unsubTitlesB();
        }
      } finally {
        wsClient.disconnect();
        await dev.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("Phase 3 CDC & reactivity routes work without functionsDir via dev-server ReactivityEngine fallback", async () => {
    const dev = await startLocalDevServer({
      port: 0,
      project: "cdc-standalone",
      dbPath: ":memory:",
      functionsDir: false,
      tickIntervalMs: 0,
    });

    const base = `${dev.url}/v1/projects/${dev.project}`;
    const secHeaders = {
      "content-type": "application/json",
      authorization: `Bearer ${dev.credentials.secretKey}`,
    };

    const wsClient = createLiveClient({
      url: dev.url,
      project: dev.project,
      publishableKey: dev.credentials.publishableKey,
      pingIntervalMs: 0,
    });

    try {
      expect(dev.backend).toBeNull();

      // Register a fine-grained subscription via POST /reactivity/subscribe
      const subRes = await fetch(`${base}/reactivity/subscribe`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({
          fnPath: "orders:byOrg",
          argsKey: '{"orgId":"org_1"}',
          mode: "row_list",
          table: "orders",
          readSet: [
            {
              kind: "scan",
              table: "orders",
              where: { orgId: "org_1" },
              resultShape: "list",
            },
          ],
        }),
      });
      expect(subRes.status).toBe(200);
      const spec = (await subRes.json()) as QueryReactivitySpec;
      expect(spec.mode).toBe("row_list");
      expect(spec.subscriptionTopic.startsWith("__fn:sub:")).toBe(true);

      const events: LiveEventMessage[] = [];
      const unsub = wsClient.subscribe(spec.subscriptionTopic, {
        onEvent: (e) => events.push(e),
      });
      await waitFor(() => wsClient.getStatus() === "connected");
      await new Promise((r) => setTimeout(r, 40));

      try {
        // Ingest CDC event for org_1 (matches) and org_2 (ignored)
        const ingRes = await fetch(`${base}/cdc/ingest`, {
          method: "POST",
          headers: secHeaders,
          body: JSON.stringify({
            source: "postgres",
            cursor: "lsn:100",
            idempotencyKey: "k-1",
            changes: [
              {
                table: "orders",
                op: "insert",
                id: "ord_1",
                before: null,
                after: { _id: "ord_1", orgId: "org_1", total: 99 },
                ts: Date.now(),
              },
              {
                table: "orders",
                op: "insert",
                id: "ord_2",
                before: null,
                after: { _id: "ord_2", orgId: "org_2", total: 50 },
                ts: Date.now(),
              },
            ],
          }),
        });
        expect(ingRes.status).toBe(200);
        const ing = (await ingRes.json()) as { accepted: number; deltaCount: number; commitSeq: number };
        expect(ing.accepted).toBe(2);
        expect(ing.deltaCount).toBe(1);
        expect(ing.commitSeq).toBe(2);

        await waitFor(() => events.length === 1);
        const payload = events[0]!.payload as RowDiffPayload;
        expect(payload.ops).toHaveLength(1);
        expect(payload.ops[0]!.id).toBe("ord_1");

        // Unsubscribe via POST /reactivity/unsubscribe
        const unregRes = await fetch(`${base}/reactivity/unsubscribe`, {
          method: "POST",
          headers: secHeaders,
          body: JSON.stringify({ subscriptionId: spec.subscriptionId }),
        });
        expect(unregRes.status).toBe(200);
        expect(await unregRes.json()).toEqual({
          removed: true,
          subscriptionId: spec.subscriptionId,
        });

        const statsRes = await fetch(`${base}/reactivity/stats`, { headers: secHeaders });
        expect(((await statsRes.json()) as ReactivityEngineStats).activeSubscriptions).toBe(0);
      } finally {
        unsub();
      }
    } finally {
      wsClient.disconnect();
      await dev.close();
    }
  });

  test("Phase 4 E2E: schema fencing & history, snapshots restore + WS invalidation, /db/search & /db/vector-search", async () => {
    const dev = await startLocalDevServer({
      port: 0,
      project: "phase4-search-snap",
      dbPath: ":memory:",
      tickIntervalMs: 0,
      functionsDir: false,
    });

    const base = `${dev.url}/v1/projects/${dev.project}`;
    const secHeaders = {
      Authorization: `Bearer ${dev.credentials.secretKey}`,
      "Content-Type": "application/json",
    };

    const wsClient = createLiveClient({
      url: dev.url,
      project: dev.project,
      publishableKey: dev.credentials.publishableKey,
      pingIntervalMs: 0,
      idleCloseMs: 60_000,
    });

    try {
      const schemaV1 = {
        version: 1,
        tables: {
          docs: {
            name: "docs",
            columns: [
              { name: "title", kind: "string", sqlType: "TEXT", optional: false, nullable: false, jsonSchema: { type: "string" } },
              { name: "body", kind: "string", sqlType: "TEXT", optional: false, nullable: false, jsonSchema: { type: "string" } },
              { name: "org", kind: "string", sqlType: "TEXT", optional: false, nullable: false, jsonSchema: { type: "string" } },
              { name: "embedding", kind: "array", sqlType: "JSON", optional: false, nullable: false, jsonSchema: { type: "array" } },
            ],
            indexes: [{ name: "by_org", fields: ["org"], unique: false }],
            searchIndexes: [{ name: "search_body", searchField: "body", filterFields: ["org"] }],
            vectorIndexes: [{ name: "vec_embedding", vectorField: "embedding", dimensions: 3, filterFields: ["org"] }],
          },
        },
      };

      // 1. Apply v1 with expectedVersion = 0
      const apply1Res = await fetch(`${base}/schema/apply`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ snapshot: schemaV1, expectedVersion: 0 }),
      });
      expect(apply1Res.status).toBe(200);
      const apply1 = (await apply1Res.json()) as { version: number; compatibility: { level: string; safe: boolean } };
      expect(apply1.version).toBe(1);
      expect(apply1.compatibility.safe).toBe(true);

      // 2. Wrong expectedVersion -> 409 conflict
      const conflictVerRes = await fetch(`${base}/schema/apply`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ snapshot: schemaV1, expectedVersion: 0 }),
      });
      expect(conflictVerRes.status).toBe(409);

      // 3. Breaking migration (drop column) blocked unless allowBreaking: true
      const breakingSchema = {
        version: 1,
        tables: {
          docs: {
            ...schemaV1.tables.docs,
            columns: schemaV1.tables.docs.columns.filter((c) => c.name !== "org"),
            indexes: [],
            searchIndexes: [{ name: "search_body", searchField: "body", filterFields: [] }],
            vectorIndexes: [{ name: "vec_embedding", vectorField: "embedding", dimensions: 3, filterFields: [] }],
          },
        },
      };
      const blockedRes = await fetch(`${base}/schema/apply`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ snapshot: breakingSchema }),
      });
      expect(blockedRes.status).toBe(409);
      const blockedBody = (await blockedRes.json()) as {
        error: string;
        details?: { compatibility?: { level: string; safe: boolean } };
      };
      expect(blockedBody.error).toBe("conflict");
      expect(blockedBody.details?.compatibility?.level).toBe("breaking");
      expect(blockedBody.details?.compatibility?.safe).toBe(false);

      // 4. Safe additive column with expectedVersion = 1 -> version 2
      const schemaV2 = {
        version: 1,
        tables: {
          docs: {
            ...schemaV1.tables.docs,
            columns: [
              ...schemaV1.tables.docs.columns,
              { name: "summary", kind: "optional", sqlType: "TEXT", optional: true, nullable: false, jsonSchema: { type: "string" } },
            ],
          },
        },
      };
      const apply2Res = await fetch(`${base}/schema/apply`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ snapshot: schemaV2, expectedVersion: 1 }),
      });
      expect(apply2Res.status).toBe(200);
      expect(((await apply2Res.json()) as { version: number }).version).toBe(2);

      // 5. GET /schema/history returns versions [2, 1]
      const histRes = await fetch(`${base}/schema/history`, { headers: secHeaders });
      expect(histRes.status).toBe(200);
      const hist = (await histRes.json()) as { history: Array<{ version: number; level: string }> };
      expect(hist.history.map((h) => h.version)).toEqual([2, 1]);

      // 6. Insert rows via /db/mutate
      const now = Date.now();
      const seedRes = await fetch(`${base}/db/mutate`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({
          statements: [
            {
              sql: `INSERT INTO "docs" ("_id", "_creationTime", "title", "body", "org", "embedding") VALUES (?, ?, ?, ?, ?, ?)`,
              params: ["d1", now, "Vector Search", "Cosine similarity vector search over SQLite edge hubs", "acme", JSON.stringify([1, 0, 0])],
            },
            {
              sql: `INSERT INTO "docs" ("_id", "_creationTime", "title", "body", "org", "embedding") VALUES (?, ?, ?, ?, ?, ?)`,
              params: ["d2", now + 1, "Full Text", "Full text FTS5 search with BM25 relevance ranking", "acme", JSON.stringify([0.9, 0.4, 0])],
            },
            {
              sql: `INSERT INTO "docs" ("_id", "_creationTime", "title", "body", "org", "embedding") VALUES (?, ?, ?, ?, ?, ?)`,
              params: ["d3", now + 2, "Other Org", "Vector search docs belonging to another tenant", "beta", JSON.stringify([1, 0, 0])],
            },
          ],
        }),
      });
      expect(seedRes.status).toBe(200);

      // 7. POST /db/search
      const searchRes = await fetch(`${base}/db/search`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({
          table: "docs",
          indexName: "search_body",
          query: "BM25 relevance",
          filter: { org: "acme" },
        }),
      });
      expect(searchRes.status).toBe(200);
      const searchJson = (await searchRes.json()) as { items: Array<{ _id: string }>; engine: string };
      expect(searchJson.items).toHaveLength(1);
      expect(searchJson.items[0]!._id).toBe("d2");

      // 8. POST /db/vector-search
      const vecRes = await fetch(`${base}/db/vector-search`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({
          table: "docs",
          indexName: "vec_embedding",
          vector: [1, 0, 0],
          filter: { org: "acme" },
          minScore: 0.85,
        }),
      });
      expect(vecRes.status).toBe(200);
      const vecJson = (await vecRes.json()) as { hits: Array<{ _id: string; _score: number }> };
      expect(vecJson.hits).toHaveLength(2);
      expect(vecJson.hits[0]!._id).toBe("d1");
      expect(vecJson.hits[0]!._score).toBeCloseTo(1, 5);
      expect(vecJson.hits[1]!._id).toBe("d2");

      // 9. Snapshots: create -> delete all rows -> restore -> verify rows + WS invalidation
      const createSnapRes = await fetch(`${base}/snapshots/create`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ label: "checkpoint-1" }),
      });
      expect(createSnapRes.status).toBe(200);
      const snap = (await createSnapRes.json()) as { id: string; rowCount: number; label: string };
      expect(snap.rowCount).toBe(3);
      expect(snap.label).toBe("checkpoint-1");

      const listSnapRes = await fetch(`${base}/snapshots`, { headers: secHeaders });
      expect(listSnapRes.status).toBe(200);
      const listedSnaps = (await listSnapRes.json()) as { snapshots: Array<{ id: string }> };
      expect(listedSnaps.snapshots.some((s) => s.id === snap.id)).toBe(true);

      // Delete all rows
      const delRes = await fetch(`${base}/db/mutate`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ sql: `DELETE FROM "docs"` }),
      });
      expect(delRes.status).toBe(200);

      const emptyCheck = await fetch(`${base}/db/query`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ table: "docs" }),
      });
      expect(((await emptyCheck.json()) as { items: unknown[] }).items).toHaveLength(0);

      // Subscribe WS to __fn:table:docs before restore
      const tableEvents: LiveEventMessage[] = [];
      const unsub = wsClient.subscribe("__fn:table:docs", {
        onEvent: (e) => tableEvents.push(e),
      });
      await new Promise((r) => setTimeout(r, 60));

      try {
        const restoreRes = await fetch(`${base}/snapshots/${encodeURIComponent(snap.id)}/restore`, {
          method: "POST",
          headers: secHeaders,
          body: JSON.stringify({}),
        });
        expect(restoreRes.status).toBe(200);
        const restored = (await restoreRes.json()) as {
          ok: boolean;
          restoredRows: number;
          restoredTables: string[];
        };
        expect(restored.ok).toBe(true);
        expect(restored.restoredRows).toBe(3);
        expect(restored.restoredTables).toEqual(["docs"]);

        await waitFor(() => tableEvents.some((e) => e.kind === "invalidate"));

        const afterRestore = await fetch(`${base}/db/query`, {
          method: "POST",
          headers: secHeaders,
          body: JSON.stringify({ table: "docs" }),
        });
        expect(((await afterRestore.json()) as { items: unknown[] }).items).toHaveLength(3);
      } finally {
        unsub();
      }
    } finally {
      wsClient.disconnect();
      await dev.close();
    }
  });

  test("Phase 4 E2E: built-in file storage (signed upload/download, public access, multipart, quota, and ctx.storage)", async () => {
    const tmpDir = mkdtempSync(join(tmpdir(), "andromedus-p4-storage-srv-"));
    const fnDir = join(tmpDir, "andromedus");
    mkdirSync(fnDir, { recursive: true });
    writeFileSync(
      join(fnDir, "files.ts"),
      `
import { action, query } from "andromedus/server";
import { v } from "andromedus/values";

export const storeNote = action({
  args: { text: v.string() },
  handler: async (ctx, args) => {
    const meta = await ctx.storage.store(args.text, {
      contentType: "text/plain",
      access: "signed",
      metadata: { from: "action" },
    });
    const url = await ctx.storage.getUrl(meta.storageId);
    return { storageId: meta.storageId, url, sha256: meta.sha256 };
  },
});

export const getInfo = query({
  args: { storageId: v.string() },
  handler: async (ctx, args) => {
    const meta = await ctx.storage.getMetadata(args.storageId);
    const url = await ctx.storage.getUrl(args.storageId);
    return { meta, url };
  },
});
`,
      "utf8",
    );

    const dev = await startLocalDevServer({
      cwd: tmpDir,
      port: 0,
      project: "phase4-storage",
      dbPath: join(tmpDir, ".andromedus", "dev.db"),
      maxStorageBytes: 256,
      tickIntervalMs: 0,
      functionsDir: fnDir,
    });

    const base = `${dev.url}/v1/projects/${dev.project}`;
    const secHeaders = {
      Authorization: `Bearer ${dev.credentials.secretKey}`,
      "Content-Type": "application/json",
    };

    try {
      // 1. Signed upload URL -> raw binary upload -> private download protection -> signed download URL
      const upUrlRes = await fetch(`${base}/storage/upload-url`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({
          contentType: "text/plain",
          maxBytes: 64,
          access: "private",
          metadata: { tag: "alpha" },
        }),
      });
      expect(upUrlRes.status).toBe(200);
      const upUrl = (await upUrlRes.json()) as { uploadUrl: string; token: string; maxBytes: number };
      expect(upUrl.maxBytes).toBe(64);

      // Exceeding maxBytes in signed token -> 413
      const tooBigRes = await fetch(upUrl.uploadUrl, {
        method: "POST",
        headers: { "Content-Type": "text/plain" },
        body: new Uint8Array(70),
      });
      expect(tooBigRes.status).toBe(413);

      // Valid signed upload (no secret key header!)
      const content = "signed-upload-bytes";
      const uploadedRes = await fetch(upUrl.uploadUrl, {
        method: "POST",
        headers: { "Content-Type": "text/plain" },
        body: content,
      });
      expect(uploadedRes.status).toBe(200);
      const uploaded = (await uploadedRes.json()) as {
        storageId: string;
        sha256: string;
        sizeBytes: number;
        access: string;
        metadata?: { tag?: string };
      };
      expect(uploaded.sizeBytes).toBe(content.length);
      expect(uploaded.sha256).toBe(createHash("sha256").update(content).digest("hex"));
      expect(uploaded.metadata?.tag).toBe("alpha");

      // Unauthenticated GET on private file -> 401
      const unauthGet = await fetch(`${base}/storage/files/${uploaded.storageId}`);
      expect(unauthGet.status).toBe(401);

      // Mint signed download URL -> GET succeeds without secret key!
      const dlUrlRes = await fetch(`${base}/storage/files/${uploaded.storageId}/url`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ expiresInSeconds: 120 }),
      });
      expect(dlUrlRes.status).toBe(200);
      const dlUrl = (await dlUrlRes.json()) as { url: string; token: string };
      const dlRes = await fetch(dlUrl.url);
      expect(dlRes.status).toBe(200);
      expect(await dlRes.text()).toBe(content);
      expect(dlRes.headers.get("x-andromedus-sha256")).toBe(uploaded.sha256);

      // GET metadata & list
      const metaRes = await fetch(`${base}/storage/files/${uploaded.storageId}/metadata`, {
        headers: secHeaders,
      });
      expect(metaRes.status).toBe(200);
      expect(((await metaRes.json()) as { storageId: string }).storageId).toBe(uploaded.storageId);

      // 2. Public file upload via secret key -> readable with NO token/key!
      const pubRes = await fetch(`${base}/storage/upload?access=public`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${dev.credentials.secretKey}`,
          "Content-Type": "text/plain",
          "X-Andromedus-Metadata": JSON.stringify({ filename: "hello.txt" }),
        },
        body: "public-hello",
      });
      expect(pubRes.status).toBe(200);
      const pubFile = (await pubRes.json()) as { storageId: string; access: string };
      expect(pubFile.access).toBe("public");
      const pubGet = await fetch(`${base}/storage/files/${pubFile.storageId}`);
      expect(pubGet.status).toBe(200);
      expect(pubGet.headers.get("content-disposition")).toContain('inline; filename="hello.txt"');
      expect(await pubGet.text()).toBe("public-hello");

      // 3. Multipart upload E2E (create -> part 1 & 2 -> complete -> verify)
      const mpCreateRes = await fetch(`${base}/storage/multipart/create`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ contentType: "application/octet-stream", access: "private" }),
      });
      expect(mpCreateRes.status).toBe(200);
      const mpInit = (await mpCreateRes.json()) as { uploadId: string };

      const p1Res = await fetch(`${base}/storage/multipart/${mpInit.uploadId}/part/1`, {
        method: "PUT",
        headers: { Authorization: `Bearer ${dev.credentials.secretKey}` },
        body: "part-A:",
      });
      expect(p1Res.status).toBe(200);
      const p1 = (await p1Res.json()) as { partNumber: number; etag: string };

      const p2Res = await fetch(`${base}/storage/multipart/${mpInit.uploadId}/part/2`, {
        method: "PUT",
        headers: { Authorization: `Bearer ${dev.credentials.secretKey}` },
        body: "part-B",
      });
      expect(p2Res.status).toBe(200);
      const p2 = (await p2Res.json()) as { partNumber: number; etag: string };

      const mpCompleteRes = await fetch(`${base}/storage/multipart/${mpInit.uploadId}/complete`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({
          parts: [
            { partNumber: 1, etag: p1.etag },
            { partNumber: 2, etag: p2.etag },
          ],
        }),
      });
      expect(mpCompleteRes.status).toBe(200);
      const mpFile = (await mpCompleteRes.json()) as { storageId: string; sha256: string };
      expect(mpFile.sha256).toBe(createHash("sha256").update("part-A:part-B").digest("hex"));

      const mpDownload = await fetch(`${base}/storage/files/${mpFile.storageId}`, {
        headers: { Authorization: `Bearer ${dev.credentials.secretKey}` },
      });
      expect(mpDownload.status).toBe(200);
      expect(await mpDownload.text()).toBe("part-A:part-B");

      // Multipart abort
      const mpAbortCreate = await fetch(`${base}/storage/multipart/create`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ contentType: "text/plain" }),
      });
      const mpAbortInit = (await mpAbortCreate.json()) as { uploadId: string };
      const abortRes = await fetch(`${base}/storage/multipart/${mpAbortInit.uploadId}`, {
        method: "DELETE",
        headers: secHeaders,
      });
      expect(abortRes.status).toBe(200);
      expect(((await abortRes.json()) as { aborted: boolean }).aborted).toBe(true);

      // 4. Backend function ctx.storage E2E via /fn/action & /fn/query
      const fnActRes = await fetch(`${base}/fn/action`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ path: "files:storeNote", args: { text: "from-fn" } }),
      });
      expect(fnActRes.status).toBe(200);
      const fnAct = (await fnActRes.json()) as {
        value: { storageId: string; url: string; sha256: string };
      };
      expect(fnAct.value.url).toContain("/storage/files/");
      const fnSignedDownload = await fetch(fnAct.value.url);
      expect(fnSignedDownload.status).toBe(200);
      expect(await fnSignedDownload.text()).toBe("from-fn");

      const fnQueryRes = await fetch(`${base}/fn/query`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ path: "files:getInfo", args: { storageId: fnAct.value.storageId } }),
      });
      expect(fnQueryRes.status).toBe(200);
      const fnQuery = (await fnQueryRes.json()) as {
        value: { meta: { storageId: string } | null; url: string | null };
      };
      expect(fnQuery.value.meta?.storageId).toBe(fnAct.value.storageId);

      // 5. Quota enforcement (maxStorageBytes = 256 -> uploading 240 bytes exceeds quota -> 429)
      const overQuotaRes = await fetch(`${base}/storage/upload`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${dev.credentials.secretKey}`,
          "Content-Type": "application/octet-stream",
        },
        body: new Uint8Array(240),
      });
      expect(overQuotaRes.status).toBe(429);
      expect(((await overQuotaRes.json()) as { error: string }).error).toBe("limit_exceeded");

      // 6. Delete file frees quota
      const delFileRes = await fetch(`${base}/storage/files/${uploaded.storageId}`, {
        method: "DELETE",
        headers: secHeaders,
      });
      expect(delFileRes.status).toBe(200);
      expect(((await delFileRes.json()) as { deleted: boolean }).deleted).toBe(true);

      const listRes = await fetch(`${base}/storage/files`, { headers: secHeaders });
      expect(listRes.status).toBe(200);
      const listJson = (await listRes.json()) as { files: Array<{ storageId: string }>; usedBytes: number };
      expect(listJson.files.some((f) => f.storageId === uploaded.storageId)).toBe(false);
    } finally {
      await dev.close();
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  test("Phase 4 E2E: heavy-compute workflow external bridge (signed dispatch -> callback completion & failure)", async () => {
    const receivedDispatches: Array<{
      rawBody: string;
      parsed: {
        workflowId: string;
        stepName: string;
        payload: unknown;
        callbackUrl: string;
        callbackToken: string;
      };
      sigHeader: string | null;
      tsHeader: string | null;
      customHeader: string | null;
    }> = [];

    const runnerServer = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (chunk: Buffer) => chunks.push(chunk));
      req.on("end", () => {
        const rawBody = Buffer.concat(chunks).toString("utf8");
        receivedDispatches.push({
          rawBody,
          parsed: JSON.parse(rawBody),
          sigHeader: (req.headers[WEBHOOK_SIGNATURE_HEADER.toLowerCase()] as string) ?? null,
          tsHeader: (req.headers[WEBHOOK_TIMESTAMP_HEADER.toLowerCase()] as string) ?? null,
          customHeader: (req.headers["x-worker-tier"] as string) ?? null,
        });
        res.writeHead(202, { "content-type": "application/json" });
        res.end(JSON.stringify({ accepted: true }));
      });
    });

    await new Promise<void>((resolveListen) => runnerServer.listen(0, "127.0.0.1", resolveListen));
    const runnerPort = (runnerServer.address() as AddressInfo).port;
    const runnerUrl = `http://127.0.0.1:${runnerPort}/compute`;

    const dev = await startLocalDevServer({
      port: 0,
      project: "phase4-workflows",
      dbPath: ":memory:",
      tickIntervalMs: 0,
      functionsDir: false,
    });

    const base = `${dev.url}/v1/projects/${dev.project}`;
    const secHeaders = {
      Authorization: `Bearer ${dev.credentials.secretKey}`,
      "Content-Type": "application/json",
    };

    try {
      // 1. Create workflow
      const createRes = await fetch(`${base}/workflows/create`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ id: "wf_gpu_1", name: "render-movie", params: { fps: 60 } }),
      });
      expect(createRes.status).toBe(200);

      // 2. Dispatch external compute step
      const dispatchRes = await fetch(`${base}/workflows/wf_gpu_1/dispatch-external`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({
          stepName: "ffmpeg_encode",
          url: runnerUrl,
          payload: { codec: "h264", width: 1920 },
          headers: { "X-Worker-Tier": "a100" },
          timeoutMs: 60_000,
        }),
      });
      expect(dispatchRes.status).toBe(200);
      const dispatched = (await dispatchRes.json()) as {
        workflowId: string;
        stepName: string;
        callbackUrl: string;
        callbackToken: string;
        status: string;
      };
      expect(dispatched.workflowId).toBe("wf_gpu_1");
      expect(dispatched.stepName).toBe("ffmpeg_encode");
      expect(dispatched.status).toBe("waiting_callback");
      expect(dispatched.callbackUrl).toContain("/workflows/wf_gpu_1/callback/ffmpeg_encode");

      // Verify external worker received valid HMAC-SHA256 signed POST
      expect(receivedDispatches).toHaveLength(1);
      const recv = receivedDispatches[0]!;
      expect(recv.customHeader).toBe("a100");
      expect(recv.parsed.payload).toEqual({ codec: "h264", width: 1920 });
      expect(recv.parsed.callbackUrl).toBe(dispatched.callbackUrl);
      expect(recv.parsed.callbackToken).toBe(dispatched.callbackToken);

      const sigValid = await verifyWebhookSignature({
        secret: dev.credentials.signingSecret,
        signatureHeader: recv.sigHeader,
        timestampHeader: recv.tsHeader,
        rawBody: recv.rawBody,
      });
      expect(sigValid).toBe(true);

      // Verify workflow state is waiting with waiting_callback step
      const wfWaitingRes = await fetch(`${base}/workflows/get`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ id: "wf_gpu_1" }),
      });
      const wfWaiting = (await wfWaitingRes.json()) as {
        instance: { status: string; waitingStepName: string; steps: Array<{ name: string; status: string }> };
      };
      expect(wfWaiting.instance.status).toBe("waiting");
      expect(wfWaiting.instance.waitingStepName).toBe("ffmpeg_encode");
      expect(wfWaiting.instance.steps[0]!.status).toBe("waiting_callback");

      // 3. Unauthorized callback without token -> 401
      const badCb = await fetch(dispatched.callbackUrl, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ok: true, output: { hacked: true } }),
      });
      expect(badCb.status).toBe(401);

      // 4. External worker posts completion callback with X-Andromedus-Callback-Token
      const cbRes = await fetch(dispatched.callbackUrl, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Andromedus-Callback-Token": dispatched.callbackToken,
        },
        body: JSON.stringify({
          ok: true,
          output: { frames: 240, outputUrl: "https://cdn.example/out.mp4" },
        }),
      });
      expect(cbRes.status).toBe(200);
      const completedDetail = (await cbRes.json()) as {
        status: string;
        steps: Array<{ name: string; status: string; output?: { frames: number; outputUrl: string } }>;
      };
      expect(completedDetail.status).toBe("running");
      expect(completedDetail.steps[0]!.status).toBe("completed");
      expect(completedDetail.steps[0]!.output).toEqual({
        frames: 240,
        outputUrl: "https://cdn.example/out.mp4",
      });

      // 5. Failed non-retryable callback transitions workflow to "errored"
      const dispatch2Res = await fetch(`${base}/workflows/wf_gpu_1/dispatch-external`, {
        method: "POST",
        headers: secHeaders,
        body: JSON.stringify({ stepName: "upscale", url: runnerUrl, payload: {} }),
      });
      expect(dispatch2Res.status).toBe(200);
      const dispatched2 = (await dispatch2Res.json()) as {
        callbackUrl: string;
        callbackToken: string;
      };
      const failCb = await fetch(
        `${dispatched2.callbackUrl}?token=${encodeURIComponent(dispatched2.callbackToken)}`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ ok: false, error: "GPU OOM", nonRetryable: true }),
        },
      );
      expect(failCb.status).toBe(200);
      const errored = (await failCb.json()) as {
        status: string;
        error: string;
        steps: Array<{ name: string; status: string; error: string | null }>;
      };
      expect(errored.status).toBe("errored");
      expect(errored.error).toBe("GPU OOM");
      const upscaleStep = errored.steps.find((s) => s.name === "upscale")!;
      expect(upscaleStep.status).toBe("failed");
      expect(upscaleStep.error).toBe("GPU OOM");
    } finally {
      await dev.close();
      await new Promise<void>((resolveClose) => runnerServer.close(() => resolveClose()));
    }
  });

  test("a restart sees changed project imports even when functions are unchanged", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-restart-"));
    const dir = join(cwd, "andromedus");
    try {
      mkdirSync(dir);
      writeFileSync(join(dir, "race.js"), `
        import { query } from "./_generated/server";
        import { version } from "../physics.js";
        export const read = query({ args: {}, handler: () => version });
      `);
      for (const version of [1, 2, 3]) {
        if (version === 3) clearDevStartupCache(dir);
        writeFileSync(join(cwd, "physics.js"), `export const version = ${version};`);
        const dev = await startLocalDevServer({ cwd, port: 0, project: "race", tickIntervalMs: 0 });
        try {
          const res = await fetch(`${dev.url}/v1/projects/race/fn/query`, {
            method: "POST",
            headers: { "content-type": "application/json", "x-andromedus-publishable-key": dev.credentials.publishableKey },
            body: JSON.stringify({ path: "race:read", args: {} }),
          });
          expect(await res.json()).toMatchObject({ value: version });
        } finally {
          await dev.close();
        }
      }
    } finally {
      clearDevStartupCache(dir);
      rmSync(cwd, { recursive: true, force: true });
    }
  });

  test("caches function staging/codegen across restarts (memory + disk) and invalidates immediately on file edits", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-fast-startup-"));
    try {
      const fnDir = join(dir, "andromedus");
      mkdirSync(fnDir, { recursive: true });

      writeFileSync(
        join(fnDir, "schema.ts"),
        `import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  notes: defineTable({
    title: v.string(),
  }),
});
`,
      );

      writeFileSync(
        join(fnDir, "notes.ts"),
        `import { v } from "andromedus/values";
import { mutation, query } from "./_generated/server";

export const version = query({
  args: {},
  handler: async () => "v1",
});

export const add = mutation({
  args: { title: v.string() },
  handler: async (ctx, { title }) => ctx.db.insert("notes", { title }),
});

export const list = query({
  args: {},
  handler: async (ctx) => ctx.db.query("notes").collect(),
});
`,
      );

      const callQuery = async (devUrl: string, project: string, pubKey: string, path: string) => {
        const res = await fetch(`${devUrl}/v1/projects/${project}/fn/query`, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-andromedus-publishable-key": pubKey,
          },
          body: JSON.stringify({ path, args: {} }),
        });
        expect(res.status).toBe(200);
        return (await res.json()) as { value: unknown };
      };

      // 1. Cold start -> cache miss, populates both memory and .andromedus/.dev-cache
      const s1 = await startLocalDevServer({
        cwd: dir,
        port: 0,
        project: "fast-boot",
        tickIntervalMs: 0,
      });
      try {
        expect(s1.startupCacheStatus).toBe("miss");
        expect(existsSync(join(dir, ".andromedus", ".dev-cache", "startup-cache.json"))).toBe(true);
        expect((await callQuery(s1.url, s1.project, s1.credentials.publishableKey, "notes:version")).value).toBe("v1");
        const mutRes = await fetch(`${s1.url}/v1/projects/${s1.project}/fn/mutation`, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-andromedus-publishable-key": s1.credentials.publishableKey,
          },
          body: JSON.stringify({ path: "notes:add", args: { title: "persisted" } }),
        });
        expect(mutRes.status).toBe(200);
      } finally {
        await s1.close();
      }

      // 2. Warm restart in same process with unchanged files -> memory cache hit
      const s2 = await startLocalDevServer({
        cwd: dir,
        port: 0,
        project: "fast-boot",
        tickIntervalMs: 0,
      });
      try {
        expect(s2.startupCacheStatus).toBe("memory");
        expect((await callQuery(s2.url, s2.project, s2.credentials.publishableKey, "notes:version")).value).toBe("v1");
        const notes = (await callQuery(s2.url, s2.project, s2.credentials.publishableKey, "notes:list")).value as Array<{
          title: string;
        }>;
        expect(notes.map((n) => n.title)).toEqual(["persisted"]);
      } finally {
        await s2.close();
      }

      // 3. Simulated cold-process restart (clear in-memory cache, keep disk cache) -> disk cache hit
      clearDevStartupCache(fnDir);
      const s3 = await startLocalDevServer({
        cwd: dir,
        port: 0,
        project: "fast-boot",
        tickIntervalMs: 0,
      });
      try {
        expect(s3.startupCacheStatus).toBe("disk");
        expect((await callQuery(s3.url, s3.project, s3.credentials.publishableKey, "notes:version")).value).toBe("v1");
      } finally {
        await s3.close();
      }

      // 4. Editing a function file immediately invalidates both memory and disk caches
      writeFileSync(
        join(fnDir, "notes.ts"),
        `import { v } from "andromedus/values";
import { mutation, query } from "./_generated/server";

export const version = query({
  args: {},
  handler: async () => "v2-updated",
});

export const add = mutation({
  args: { title: v.string() },
  handler: async (ctx, { title }) => ctx.db.insert("notes", { title }),
});

export const list = query({
  args: {},
  handler: async (ctx) => ctx.db.query("notes").collect(),
});
`,
      );
      const s4 = await startLocalDevServer({
        cwd: dir,
        port: 0,
        project: "fast-boot",
        tickIntervalMs: 0,
      });
      try {
        expect(s4.startupCacheStatus).toBe("miss");
        expect((await callQuery(s4.url, s4.project, s4.credentials.publishableKey, "notes:version")).value).toBe(
          "v2-updated",
        );
      } finally {
        await s4.close();
      }

      // 5. Removing `_generated` forces codegen + rebuild even when source files are unchanged
      rmSync(join(fnDir, "_generated"), { recursive: true, force: true });
      const s5 = await startLocalDevServer({
        cwd: dir,
        port: 0,
        project: "fast-boot",
        tickIntervalMs: 0,
      });
      try {
        expect(s5.startupCacheStatus).toBe("miss");
        expect(existsSync(join(fnDir, "_generated", "server.ts"))).toBe(true);
        expect((await callQuery(s5.url, s5.project, s5.credentials.publishableKey, "notes:version")).value).toBe(
          "v2-updated",
        );
      } finally {
        await s5.close();
      }
    } finally {
      clearDevStartupCache(join(dir, "andromedus"));
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("Track 4 P0: returns 400 on malformed percent-encoded URLs, enforces loopback-only CORS, and guards WS Origin & auth", async () => {
    const dev = await startLocalDevServer({
      port: 0,
      project: "sec-local",
      dbPath: ":memory:",
      tickIntervalMs: 0,
      functionsDir: false,
      allowedOrigins: ["https://trusted.example.com"],
    });

    const rawHttpRequest = (raw: string): Promise<string> =>
      new Promise((resolve, reject) => {
        const sock = netConnect({ host: "127.0.0.1", port: dev.port });
        let out = "";
        sock.on("data", (chunk: Buffer) => {
          out += chunk.toString("utf8");
          if (out.includes("\r\n\r\n")) {
            sock.destroy();
            resolve(out);
          }
        });
        sock.on("error", reject);
        sock.write(raw);
      });

    try {
      // 1. Malformed percent-encoded paths on WS upgrade and HTTP return 400 cleanly without crashing
      const malformedWs1 = await rawHttpRequest(
        [
          "GET /ws/%E0%A4%A HTTP/1.1",
          `Host: 127.0.0.1:${dev.port}`,
          "Upgrade: websocket",
          "Connection: Upgrade",
          "Sec-WebSocket-Key: " + randomBytes(16).toString("base64"),
          "Sec-WebSocket-Version: 13",
          "",
          "",
        ].join("\r\n"),
      );
      expect(malformedWs1).toMatch(/^HTTP\/1\.1 400\b/);

      const malformedWs2 = await rawHttpRequest(
        [
          "GET /v1/projects/%E0%A4%A/ws HTTP/1.1",
          `Host: 127.0.0.1:${dev.port}`,
          "Upgrade: websocket",
          "Connection: Upgrade",
          "Sec-WebSocket-Key: " + randomBytes(16).toString("base64"),
          "Sec-WebSocket-Version: 13",
          "",
          "",
        ].join("\r\n"),
      );
      expect(malformedWs2).toMatch(/^HTTP\/1\.1 400\b/);

      const malformedHttp = await rawHttpRequest(
        `GET /v1/projects/%E0%A4%A/stats HTTP/1.1\r\nHost: 127.0.0.1:${dev.port}\r\nConnection: close\r\n\r\n`,
      );
      expect(malformedHttp).toMatch(/^HTTP\/1\.1 400\b/);

      // Server is still alive & healthy after malformed URLs
      const healthOk = await fetch(`${dev.url}/healthz`);
      expect(healthOk.status).toBe(200);

      // 2. CORS allows loopback + configured allowedOrigins, and NEVER reflects untrusted origins
      for (const allowed of [
        "http://localhost:3000",
        "https://localhost:8443",
        "http://127.0.0.1:5173",
        "http://[::1]:4000",
        "https://trusted.example.com",
      ]) {
        const res = await fetch(`${dev.url}/healthz`, { headers: { Origin: allowed } });
        expect(res.status).toBe(200);
        expect(res.headers.get("access-control-allow-origin")).toBe(allowed);
      }

      for (const blocked of [
        "https://evil.example.com",
        "http://localhost.evil.com",
        "http://127.0.0.1.evil.com",
        "null",
      ]) {
        const res = await fetch(`${dev.url}/healthz`, { headers: { Origin: blocked } });
        expect(res.status).toBe(200);
        expect(res.headers.get("access-control-allow-origin")).toBeNull();
      }

      // 3. Untrusted Origin on WS upgrade is rejected with 403
      const badOriginWs = await rawHttpRequest(
        [
          `GET /v1/projects/${dev.project}/ws?pk=${encodeURIComponent(dev.credentials.publishableKey)} HTTP/1.1`,
          `Host: 127.0.0.1:${dev.port}`,
          "Origin: https://evil.example.com",
          "Upgrade: websocket",
          "Connection: Upgrade",
          "Sec-WebSocket-Key: " + randomBytes(16).toString("base64"),
          "Sec-WebSocket-Version: 13",
          "",
          "",
        ].join("\r\n"),
      );
      expect(badOriginWs).toMatch(/^HTTP\/1\.1 403\b/);

      // 4. Unauthenticated WS upgrade (no pk, no token) is rejected with 401
      const unauthWs = await rawHttpRequest(
        [
          `GET /v1/projects/${dev.project}/ws HTTP/1.1`,
          `Host: 127.0.0.1:${dev.port}`,
          "Upgrade: websocket",
          "Connection: Upgrade",
          "Sec-WebSocket-Key: " + randomBytes(16).toString("base64"),
          "Sec-WebSocket-Version: 13",
          "",
          "",
        ].join("\r\n"),
      );
      expect(unauthWs).toMatch(/^HTTP\/1\.1 401\b/);

      // 5. Valid WS auth paths: ?pk=..., andromedus.pk.* subprotocol, durango-live.pk.* subprotocol, and valid JWT
      const pkQueryWs = await rawHttpRequest(
        [
          `GET /v1/projects/${dev.project}/ws?pk=${encodeURIComponent(dev.credentials.publishableKey)} HTTP/1.1`,
          `Host: 127.0.0.1:${dev.port}`,
          "Origin: http://localhost:3000",
          "Upgrade: websocket",
          "Connection: Upgrade",
          "Sec-WebSocket-Key: " + randomBytes(16).toString("base64"),
          "Sec-WebSocket-Version: 13",
          "",
          "",
        ].join("\r\n"),
      );
      expect(pkQueryWs).toMatch(/^HTTP\/1\.1 101\b/);

      const altProtoWs = await rawHttpRequest(
        [
          `GET /v1/projects/${dev.project}/ws HTTP/1.1`,
          `Host: 127.0.0.1:${dev.port}`,
          "Upgrade: websocket",
          "Connection: Upgrade",
          "Sec-WebSocket-Key: " + randomBytes(16).toString("base64"),
          "Sec-WebSocket-Version: 13",
          `Sec-WebSocket-Protocol: ${WS_SUBPROTOCOL_V1}, andromedus.pk.${dev.credentials.publishableKey}`,
          "",
          "",
        ].join("\r\n"),
      );
      expect(altProtoWs).toMatch(/^HTTP\/1\.1 101\b/);

      const legacyProtoWs = await rawHttpRequest(
        [
          `GET /v1/projects/${dev.project}/ws HTTP/1.1`,
          `Host: 127.0.0.1:${dev.port}`,
          "Upgrade: websocket",
          "Connection: Upgrade",
          "Sec-WebSocket-Key: " + randomBytes(16).toString("base64"),
          "Sec-WebSocket-Version: 13",
          `Sec-WebSocket-Protocol: ${WS_SUBPROTOCOL_V1}, ${WS_SUBPROTOCOL_PK_PREFIX}${dev.credentials.publishableKey}`,
          "",
          "",
        ].join("\r\n"),
      );
      expect(legacyProtoWs).toMatch(/^HTTP\/1\.1 101\b/);
    } finally {
      await dev.close();
    }
  });

  test("Track 4 P1: hello.rpc=true, WS RPC (query/mutation/action + idempotency), live watchQuery pushes, and canonical AppError across HTTP/WS/watchQuery", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-ws-rpc-watch-"));
    try {
      const fnDir = join(dir, "andromedus");
      mkdirSync(fnDir, { recursive: true });

      writeFileSync(
        join(fnDir, "schema.ts"),
        `import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  todos: defineTable({
    title: v.string(),
    done: v.boolean(),
    owner: v.string(),
  }).index("by_owner", ["owner"]),
  audit: defineTable({
    note: v.string(),
  }),
});
`,
      );

      writeFileSync(
        join(fnDir, "todos.ts"),
        `import { v } from "andromedus/values";
import { AppError } from "andromedus/functions";
import { action, mutation, query } from "./_generated/server";

export const list = query({
  args: { owner: v.optional(v.string()) },
  handler: async (ctx, { owner }) => {
    if (owner) {
      return ctx.db.query("todos").withIndex("by_owner", (q) => q.eq("owner", owner)).collect();
    }
    return ctx.db.query("todos").collect();
  },
});

export const whoami = query({
  args: {},
  handler: async (ctx) => {
    const user = ctx.auth.requireUser();
    return { id: user.id, name: user.name ?? null };
  },
});

export const failWithAppError = query({
  args: {
    code: v.string(),
    msg: v.string(),
    detailKey: v.optional(v.string()),
  },
  handler: async (_ctx, { code, msg, detailKey }) => {
    throw new AppError(msg, {
      code: code as any,
      ...(detailKey ? { data: { detailKey, retries: 2 } } : {}),
    });
  },
});

export const add = mutation({
  args: { title: v.string(), owner: v.optional(v.string()) },
  handler: async (ctx, { title, owner }) => {
    const resolvedOwner = owner ?? ctx.auth.getUser()?.id ?? "anon";
    const id = await ctx.db.insert("todos", { title, done: false, owner: resolvedOwner });
    return { id, title, owner: resolvedOwner };
  },
});

export const addAudit = mutation({
  args: { note: v.string() },
  handler: async (ctx, { note }) => {
    return ctx.db.insert("audit", { note });
  },
});

export const createViaAction = action({
  args: { title: v.string() },
  handler: async (ctx, { title }) => {
    const user = ctx.auth.requireUser();
    return ctx.runMutation("todos:add" as any, { title: "action:" + title, owner: user.id });
  },
});
`,
      );

      runCodegen(fnDir);

      const dev = await startLocalDevServer({
        cwd: dir,
        port: 0,
        project: "parity-local",
        dbPath: ":memory:",
        tickIntervalMs: 0,
      });

      const base = `${dev.url}/v1/projects/${dev.project}`;
      const pubHeaders = {
        "content-type": "application/json",
        "x-andromedus-publishable-key": dev.credentials.publishableKey,
      };

      try {
        // 1. Verify raw `hello` frame advertises `rpc: true`
        const rawWs = new WebSocket(
          `${dev.wsUrl}?publishableKey=${encodeURIComponent(dev.credentials.publishableKey)}`,
          [WS_SUBPROTOCOL_V1],
        );
        const rawFrames: Array<Record<string, unknown>> = [];
        rawWs.addEventListener("message", (ev) => {
          rawFrames.push(JSON.parse(String(ev.data)) as Record<string, unknown>);
        });
        await waitFor(() => rawFrames.some((f) => f.type === "hello"));
        const hello = rawFrames.find((f) => f.type === "hello")!;
        expect(hello.rpc).toBe(true);

        // Raw `query_subscribe` receiving canonical AppError in `query_error` (including details.data)
        rawWs.send(
          JSON.stringify({
            type: "query_subscribe",
            subId: "err_sub_1",
            path: "todos:failWithAppError",
            args: { code: "forbidden", msg: "Workspace locked", detailKey: "ws_123" },
          }),
        );
        await waitFor(() => rawFrames.some((f) => f.type === "query_error" && f.subId === "err_sub_1"));
        const rawQueryErr = rawFrames.find((f) => f.type === "query_error" && f.subId === "err_sub_1")!;
        expect(rawQueryErr.code).toBe("forbidden");
        expect(rawQueryErr.message).toBe("Workspace locked");
        expect(rawQueryErr.details).toEqual({ data: { detailKey: "ws_123", retries: 2 } });

        // Raw `query_subscribe` for `requireUser()` -> unauthorized
        rawWs.send(
          JSON.stringify({
            type: "query_subscribe",
            subId: "auth_sub_1",
            path: "todos:whoami",
            args: {},
          }),
        );
        await waitFor(() => rawFrames.some((f) => f.type === "query_error" && f.subId === "auth_sub_1"));
        const authQueryErr = rawFrames.find((f) => f.type === "query_error" && f.subId === "auth_sub_1")!;
        expect(authQueryErr.code).toBe("unauthorized");
        rawWs.close(1000);

        // 2. Canonical AppError over HTTP `/fn/query` for all error codes + requireUser() 401
        const httpErrorMatrix: Array<[string, number]> = [
          ["unauthorized", 401],
          ["forbidden", 403],
          ["not_found", 404],
          ["conflict", 409],
          ["invalid", 400],
          ["limit_exceeded", 429],
        ];
        for (const [code, expectedStatus] of httpErrorMatrix) {
          const res = await fetch(`${base}/fn/query`, {
            method: "POST",
            headers: pubHeaders,
            body: JSON.stringify({
              path: "todos:failWithAppError",
              args: { code, msg: `err:${code}`, detailKey: `k_${code}` },
            }),
          });
          expect(res.status).toBe(expectedStatus);
          const body = (await res.json()) as { error: string; message: string; details?: unknown };
          expect(body.error).toBe(code);
          expect(body.message).toBe(`err:${code}`);
          expect(body.details).toEqual({ data: { detailKey: `k_${code}`, retries: 2 } });
        }

        const httpUnauth = await fetch(`${base}/fn/query`, {
          method: "POST",
          headers: pubHeaders,
          body: JSON.stringify({ path: "todos:whoami", args: {} }),
        });
        expect(httpUnauth.status).toBe(401);
        expect((await httpUnauth.json()) as { error: string }).toMatchObject({ error: "unauthorized" });

        // 3. Full SDK client over WS RPC (`transport: "ws"`) + `watchQuery` live updates
        const tokenAda = await createClientToken({
          secret: dev.credentials.signingSecret,
          user: { id: "usr_ada", name: "Ada" },
          expiresInSeconds: 3600,
        });

        const client = createLiveClient({
          url: dev.url,
          project: dev.project,
          publishableKey: dev.credentials.publishableKey,
          token: tokenAda,
          transport: "ws",
          pingIntervalMs: 0,
        });

        try {
          // WS RPC query with auth session
          const me = await client.query("todos:whoami" as any, {});
          expect(me).toEqual({ id: "usr_ada", name: "Ada" });

          // Subscribe with watchQuery -> receives initial snapshot immediately
          const snapshots: Array<Array<{ _id: string; title: string }>> = [];
          const unwatch = client.watchQuery(
            "todos:list" as any,
            { owner: "usr_ada" },
            (val: any) => {
              snapshots.push(val);
            },
          );
          await waitFor(() => snapshots.length === 1);
          expect(snapshots[0]).toEqual([]);

          // WS RPC mutation with idempotencyKey -> creates 1 row AND triggers watchQuery push!
          const created1 = await client.mutationWithId("op_create_1", "todos:add" as any, {
            title: "first task",
          });
          expect(created1).toMatchObject({ title: "first task", owner: "usr_ada" });

          await waitFor(() => snapshots.length === 2);
          expect(snapshots[1]!.map((t) => t.title)).toEqual(["first task"]);

          // Replaying same idempotencyKey + same args returns cached receipt without inserting a duplicate!
          const replay1 = await client.mutationWithId("op_create_1", "todos:add" as any, {
            title: "first task",
          });
          expect(replay1).toEqual(created1);
          const allAfterReplay = (await client.query("todos:list" as any, { owner: "usr_ada" })) as any[];
          expect(allAfterReplay).toHaveLength(1);

          // Reusing same idempotencyKey with DIFFERENT args -> 409 conflict
          try {
            await client.mutationWithId("op_create_1", "todos:add" as any, { title: "different" });
            throw new Error("expected conflict");
          } catch (err) {
            expect(err).toBeInstanceOf(AndromedusError);
            expect((err as AndromedusError).code).toBe("conflict");
            expect((err as AndromedusError).status).toBe(409);
          }

          // Writing to unrelated table `audit` must NOT push a spurious update to `todos:list` watcher
          await client.mutation("todos:addAudit" as any, { note: "unrelated" });
          await new Promise((r) => setTimeout(r, 50));
          expect(snapshots).toHaveLength(2);

          // WS RPC action calling ctx.runMutation -> triggers watchQuery push!
          const fromAction = await client.action("todos:createViaAction" as any, { title: "second" });
          expect(fromAction).toMatchObject({ title: "action:second", owner: "usr_ada" });
          await waitFor(() => snapshots.length === 3);
          expect(snapshots[2]!.map((t) => t.title)).toEqual(["first task", "action:second"]);

          // WS RPC AppError preserves code, status, message, and details.data!
          try {
            await client.query("todos:failWithAppError" as any, {
              code: "not_found",
              msg: "Coupon missing",
              detailKey: "SAVE20",
            });
            throw new Error("expected AppError");
          } catch (err) {
            expect(err).toBeInstanceOf(AndromedusError);
            const ae = err as AndromedusError;
            expect(ae.code).toBe("not_found");
            expect(ae.status).toBe(404);
            expect(ae.message).toBe("Coupon missing");
            expect(ae.details).toEqual({ data: { detailKey: "SAVE20", retries: 2 } });
          }

          // Unwatch stops receiving further updates
          unwatch();
          await new Promise((r) => setTimeout(r, 30));
          await client.mutation("todos:add" as any, { title: "after unwatch" });
          await new Promise((r) => setTimeout(r, 50));
          expect(snapshots).toHaveLength(3);
        } finally {
          client.disconnect();
        }
      } finally {
        await dev.close();
      }
    } finally {
      clearDevStartupCache(join(dir, "andromedus"));
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("E2E: ephemeral publish and publishBatch deliver over real WebSocket without persisting to replay ring", async () => {
    const dev = await startLocalDevServer({
      port: 0,
      project: "ephemeral-e2e",
      dbPath: ":memory:",
      tickIntervalMs: 0,
      functionsDir: false,
    });

    try {
      const server = createLiveServer({
        url: dev.url,
        project: dev.project,
        secretKey: dev.credentials.secretKey,
      });
      const client = createLiveClient({
        url: dev.url,
        project: dev.project,
        publishableKey: dev.credentials.publishableKey,
        pingIntervalMs: 0,
      });

      const received: LiveEventMessage[] = [];
      const unsub = client.subscribe("stream:chat", { onEvent: (ev) => received.push(ev) });
      try {
        await waitFor(() => client.getStatus() === "connected");
        // Allow subscribe frame to reach server
        await new Promise((r) => setTimeout(r, 40));

        const eph = await server.publish(
          "stream:chat",
          { event: "token.delta", payload: { text: "Hello" } },
          { ephemeral: true },
        );
        expect(eph).toEqual({ seq: 0, delivered: 1 });

        const batch = await server.publishBatch([
          { topic: "stream:chat", event: "token.delta", payload: { text: " world" }, ephemeral: true },
          { topic: "stream:chat", event: "message.final", payload: { text: "Hello world" }, ephemeral: false },
          { topic: "stream:chat", event: "typing.stop", payload: {}, ephemeral: true },
        ]);
        expect(batch.delivered).toBe(3);
        expect(batch.results[0]).toEqual({ seq: 0, delivered: 1 });
        expect(batch.results[1]!.seq).toBeGreaterThan(0);
        expect(batch.results[2]).toEqual({ seq: 0, delivered: 1 });

        await waitFor(() => received.length === 4);
        expect(received.map((e) => ({ kind: e.kind, event: e.event, seqZero: e.seq === 0 }))).toEqual([
          { kind: "ephemeral", event: "token.delta", seqZero: true },
          { kind: "ephemeral", event: "token.delta", seqZero: true },
          { kind: "delta", event: "message.final", seqZero: false },
          { kind: "ephemeral", event: "typing.stop", seqZero: true },
        ]);

        // Reconnect with since: 0 on a fresh client -> ONLY the 1 durable event replays, NOT the 3 ephemeral ones!
        const replayed: LiveEventMessage[] = [];
        const client2 = createLiveClient({
          url: dev.url,
          project: dev.project,
          publishableKey: dev.credentials.publishableKey,
          pingIntervalMs: 0,
        });
        const unsub2 = client2.subscribe("stream:chat", {
          since: 0,
          onEvent: (ev) => replayed.push(ev),
        });
        try {
          await waitFor(() => replayed.length === 1);
          await new Promise((r) => setTimeout(r, 40));
          expect(replayed).toHaveLength(1);
          expect(replayed[0]!.kind).toBe("delta");
          expect(replayed[0]!.event).toBe("message.final");
        } finally {
          unsub2();
          client2.disconnect();
        }
      } finally {
        unsub();
        client.disconnect();
      }
    } finally {
      await dev.close();
    }
  });
});
