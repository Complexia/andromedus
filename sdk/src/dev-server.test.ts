import { describe, expect, test } from "bun:test";
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  createLiveClient,
  type LiveEventMessage,
  type LivePresencePeer,
} from "./index.js";
import { runCodegen } from "./codegen.js";
import { startLocalDevServer } from "./dev-server.js";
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

        // WebSocket upgrade accepts X-Andromedus-Publishable-Key and rejects invalid ones
        const wsNew = createLiveClient({
          url: dev.url,
          project: dev.project,
          authTransport: "header",
          headers: { "X-Andromedus-Publishable-Key": dev.credentials.publishableKey },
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
        onFunctionsReload: (info) => reloads.push(info.manifest.version),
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
        writeFileSync(join(fnDir, "tasks.ts"), updatedTasks);

        await waitFor(() => reloads.length >= 1 && reloadEvents.length >= 1, 5_000);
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
  });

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
});
