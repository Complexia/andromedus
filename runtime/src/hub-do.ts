import { payerName, updateBudget, type Reservation } from "./payer-budget";
import { enqueueShard } from "./workflow-shard";
import { provider } from "./capabilities";
import { functionsDisabled, previewsDisabled } from "./hosted-budgets";
import { ReadCheckpoint } from "./read-checkpoint";
import { UsageBatch } from "./usage-batch";
import { meter, type Counters, type MeterRequest, type Operation, type UsageAccount } from "./account-usage";
import { DurableObject } from "cloudflare:workers";
import { buildRuntimeContext, getProjectConfig } from "./config-store";
import {
  estimateSqlRowBytes,
  MAX_DB_QUERY_RESULT_BYTES,
  StandaloneLiveHubCore,
  type ExportedDeployment,
  type LiveSocketHandle,
  type StandaloneSocketAttachment,
} from "./hub-core";
import {
  INTERNAL_CONTEXT_HEADER,
  INTERNAL_SECRET_AUTHED_HEADER,
  INTERNAL_SUBPROTOCOL_HEADER,
  type LiveHubRuntimeContext,
  INTERNAL_USER_HEADER,
  LiveError,
  type LiveEnv,
  type LiveUser,
} from "./types";

const socketAttachmentCache = new WeakMap<WebSocket, StandaloneSocketAttachment>();
const socketHandleCache = new WeakMap<WebSocket, LiveSocketHandle>();

function wrapWebSocket(ws: WebSocket): LiveSocketHandle {
  let handle = socketHandleCache.get(ws);
  if (handle) return handle;
  handle = {
    send: (data) => ws.send(data),
    close: (code, reason) => ws.close(code, reason),
    getAttachment: () => {
      const cached = socketAttachmentCache.get(ws);
      if (cached) return cached;
      try {
        const parsed = (ws.deserializeAttachment() as StandaloneSocketAttachment | null) ?? null;
        if (parsed) socketAttachmentCache.set(ws, parsed);
        return parsed;
      } catch {
        return null;
      }
    },
    setAttachment: (attachment) => {
      socketAttachmentCache.set(ws, attachment);
      ws.serializeAttachment(attachment);
    },
  };
  socketHandleCache.set(ws, handle);
  return handle;
}

function parseUserHeader(raw: string | null): { user: LiveUser | null; expiresAt: number | null } {
  if (!raw) return { user: null, expiresAt: null };
  try {
    const parsed = JSON.parse(raw) as { user?: LiveUser | null; expiresAt?: number | null };
    return {
      user: parsed.user ?? null,
      expiresAt: typeof parsed.expiresAt === "number" ? parsed.expiresAt : null,
    };
  } catch {
    return { user: null, expiresAt: null };
  }
}

type SocketCheck = { account: UsageAccount; source: string; at: number };
const socketInterval = 15 * 60_000;

type Outbox = { last: number; queue: MeterRequest[] };

export class DurangoLiveHub extends DurableObject<LiveEnv> {
  private reads = 0;
  private writes = 0;
  private filesDirty = true;
  private reportedDatabase?: number;
  private active = 0;
  private activeSince = 0;
  private refreshedAt = 0;
  private calls = 0;
  private fileReads = 0;
  private fileWrites = 0;
  private settled: string[] = [];
  private sending?: Promise<void>;
  private retryAt = 0;
  private readWake = 0;
  private socketCheck?: SocketCheck;
  private socketGeneration = 0;

  private async scheduleAlarm(business?: number) {
    const next = Math.min(business ?? Infinity, this.readWake || Infinity, this.retryAt || Infinity, this.socketCheck?.at ?? Infinity);
    if (Number.isFinite(next)) await this.ctx.storage.setAlarm(next);
    else await this.ctx.storage.deleteAlarm();
  }

  private async armReads() {
    if (this.readWake) return;
    const at = this.readWake = Date.now() + 300;
    try {
      const alarm = await this.ctx.storage.getAlarm();
      if (!alarm || alarm > at) await this.ctx.storage.setAlarm(at);
    } catch {
      this.readWake = 0;
      this.core.flushDeferredObservability();
      await this.batch.flushReads();
    }
  }

  private async armSockets(account: UsageAccount, source: string, delay: number) {
    const at = Date.now() + delay;
    if (this.socketCheck && this.socketCheck.at <= at && this.socketCheck.source === source &&
        this.socketCheck.account.mode === account.mode && this.socketCheck.account.owner === account.owner) return;
    this.socketCheck = { account, source, at };
    this.ctx.storage.kv.put("socketCheck", this.socketCheck);
    const wake = await this.ctx.storage.getAlarm();
    if (!wake || at < wake) await this.ctx.storage.setAlarm(at);
  }

  private async repairSockets(check: SocketCheck) {
    const generation = this.socketGeneration;
    const before = Date.now();
    const active: string[] = [];
    for (const ws of this.ctx.getWebSockets()) {
      const attachment = wrapWebSocket(ws).getAttachment();
      if (attachment && ws.readyState === WebSocket.OPEN) active.push(attachment.connId);
    }
    let failed = false;
    try {
      const result = await meter(this.env, check.account, { kind: "sockets", active, before: before - 10_000 }, check.source);
      failed = !!result?.socketsPending;
    } catch { failed = true; }
    if (this.socketCheck !== check) return;
    this.socketCheck = undefined;
    if (failed || active.length || generation !== this.socketGeneration)
      await this.armSockets(check.account, check.source, failed ? 60_000 : socketInterval);
    else this.ctx.storage.kv.delete("socketCheck");
  }

  private pending = true;
  private readonly checkpoint: ReadCheckpoint;
  private batch = new UsageBatch(
    async (account, source, op) => await meter(this.env, account, op, source) ?? {},
    async (account, source, report) => { await this.settle(account, source, report); },
    (flush, delay) => this.ctx.waitUntil(scheduler.wait(delay).then(flush).catch(() => {
      this.filesDirty = true;
      console.error("Deferred usage settlement failed");
    })),
    Date.now,
    (account, source, report) => !this.pending && this.checkpoint.save(account, source, report, this.reportedDatabase),
  );

  // One FIFO per hub. Keep a report until the account acknowledges its
  // sequence. Lost responses and object restarts must never debit twice.
  private async flush() {
    if (!this.pending) return;
    if (this.sending) return this.sending;
    this.sending = this.drain().catch(async error => {
      this.retryAt = Date.now() + 60_000;
      const alarm = await this.ctx.storage.getAlarm();
      if (!alarm || alarm > this.retryAt) await this.ctx.storage.setAlarm(this.retryAt);
      throw error;
    });
    try {
      await this.sending;
    } finally {
      this.sending = undefined;
    }
  }

  private async drain() {
    const kv = this.ctx.storage.kv;
    for (;;) {
      const [item] = kv.list<MeterRequest>({ prefix: "usage:", limit: 1 });
      if (!item) {
        const outbox = kv.get<Outbox>("outbox");
        if (!outbox?.queue.length) {
          this.pending = false;
          this.retryAt = 0;
          return;
        }
        const { account, source, op } = outbox.queue[0]!;
        await meter(this.env, account, op, source);
        if (op.kind === "report" && source) {
          this.checkpoint.ack(account, source, op);
          if (op.releases?.length) {
            for (const rel of op.releases) {
              if (typeof rel === "object") {
                if (this.acknowledgedReleases.size >= 64) this.acknowledgedReleases.clear();
                this.acknowledgedReleases.add(this.releaseAckKey(account, source, rel.day, rel.id));
              }
            }
          }
        }
        if (op.kind === "report" && op.snapshot?.database !== undefined) this.reportedDatabase = op.snapshot.database;
        // New completions can append while awaiting the account.
        const latest = kv.get<Outbox>("outbox")!;
        latest.queue.shift();
        kv.put("outbox", latest);
        continue;
      }
      const [id, { account, source, op }] = item;
      await meter(this.env, account, op, source);
      kv.delete(id);
    }
  }

  private async settle(account: UsageAccount, source: string, op: Extract<Operation, { kind: "report" }>) {
    if (account.mode === "shadow") return meter(this.env, account, op, source);
    // Unchanged reads can settle with the window itself as a one-use receipt.
    // Persist on failure only. A crash before delivery loses the unbilled tail.
    if (op.window && !this.pending && !op.settled?.length && !op.releases?.length &&
        !op.units.rowsWritten && !op.units.fileWrites && !op.units.calls &&
        op.snapshot?.files === undefined && op.snapshot?.database === this.reportedDatabase) {
      op = { ...op, direct: true, snapshot: undefined };
      try {
        await meter(this.env, account, op, source);
        return;
      } catch { /* Queue the same single-use receipt for recovery. */ }
    }
    const kv = this.ctx.storage.kv;
    // Checkpoint the sequence in the same row as the queued counters.
    const outbox = kv.get<Outbox>("outbox") ?? { last: kv.get<number>("lastSequence") ?? 0, queue: [] };
    const sequence = outbox.last = Math.max(Date.now() * 1000, outbox.last + 1);
    outbox.queue.push({ account, source, op: { ...op, sequence } });
    this.ctx.storage.transactionSync(() => {
      kv.put("outbox", outbox);
      if (op.window && op.releases?.length) this.checkpoint.discard(op.window);
    });
    this.pending = true;
    await this.flush();
  }
  private releases = new Map<string, { day: number; id: string }>();
  private acknowledgedReleases = new Set<string>();

  private releaseAckKey(account: UsageAccount, source: string, day: number, id: string): string {
    return `${account.owner}\0${account.mode}\0${account.revision}\0${source}\0${day}\0${id}`;
  }

  private measure(query: string, cursor: { rowsRead: number; rowsWritten: number }) {
    if (cursor.rowsWritten && /_live_storage_/.test(query)) this.filesDirty = true;
    // Service bookkeeping and console logging are not customer database writes.
    if (!this.active || /^\s*(?:SELECT [^\n]+ FROM|INSERT (?:OR REPLACE )?INTO|DELETE FROM) _live_(meta|exec_logs|function_hours)\b/i.test(query)) return;
    this.reads += cursor.rowsRead;
    this.writes += cursor.rowsWritten;
  }

  private readonly core: StandaloneLiveHubCore;

  constructor(ctx: DurableObjectState, env: LiveEnv) {
    super(ctx, env);
    this.checkpoint = new ReadCheckpoint(ctx.storage.kv, 16);
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    this.core = new StandaloneLiveHubCore({
      deferObservability: true,
      onFile: op => { if (this.active) op === "read" ? this.fileReads++ : this.fileWrites++; },
      reserveFile: async bytes => {
        const { account, projectId, hub } = this.core.getRuntimeContext();
        if (!account || account.mode === "shadow") return () => {};
        const id = crypto.randomUUID();
        await meter(this.env, account, { kind: "reserve", id, bytes }, projectId + ":" + hub);
        return () => { this.settled.push(id); this.filesDirty = true; };
      },
      onIsolate: release => {
        if (!this.active) return;
        this.calls++;
        const day = Math.floor(Date.now() / 86_400_000);
        this.releases.set(day + ":" + release, { day, id: release });
      },
      sql: {
        exec: <T extends Record<string, unknown>>(query: string, ...params: unknown[]) => {
          const cursor = this.ctx.storage.sql.exec(query, ...params);
          const rows = cursor.toArray();
          this.measure(query, cursor);
          return rows as unknown as T[];
        },
        execBounded: <T extends Record<string, unknown>>(maxRows: number, query: string, ...params: unknown[]) => {
          const cursor = this.ctx.storage.sql.exec(query, ...params);
          const rows: T[] = [];
          let totalBytes = 0;
          let truncated = false;
          try {
            for (const row of cursor) {
              if (rows.length >= maxRows) {
                truncated = true;
                break;
              }
              const record = row as unknown as T;
              totalBytes += estimateSqlRowBytes(record);
              if (totalBytes > MAX_DB_QUERY_RESULT_BYTES) {
                throw new LiveError(
                  "payload_too_large",
                  `SQL query result exceeded maximum allowed size (${MAX_DB_QUERY_RESULT_BYTES} bytes). Add a LIMIT or select fewer columns.`,
                  413,
                );
              }
              rows.push(record);
            }
          } finally { this.measure(query, cursor); }
          return { rows, truncated };
        },
        transactionSync: <T>(fn: () => T): T => this.ctx.storage.transactionSync(fn),
      },
      sockets: {
        list: () => this.ctx.getWebSockets().map(wrapWebSocket),
      },
      alarm: {
        set: ts => this.scheduleAlarm(ts),
        delete: () => this.scheduleAlarm(),
      },
      getDatabaseSize: () => this.ctx.storage.sql.databaseSize,
      deleteAll: async () => {
        this.socketCheck = undefined;
        await this.ctx.storage.deleteAlarm();
        await this.ctx.storage.deleteAll();
      },
      storageBucket: env.STORAGE_BUCKET,
      functionLoader: env.FUNCTION_LOADER,
      provider: provider(env),
      shard: (project,...args) => enqueueShard(env,project.projectSlug,project.projectId,...args),
      disabled: project => functionsDisabled(env) || previewsDisabled(env,project),
      refreshContext: async ({ projectSlug, hub }) => {
        const project = await getProjectConfig(projectSlug, env, { bypassCache: true });
        return project && buildRuntimeContext(project, hub);
      },
    });
    this.ctx.blockConcurrencyWhile(async () => {
      this.core.initSchema();
      this.ctx.storage.transactionSync(() => this.checkpoint.recover());
      const kv = this.ctx.storage.kv;
      this.socketCheck = kv.get<SocketCheck>("socketCheck");
      if (this.socketCheck) {
        const alarm = await this.ctx.storage.getAlarm();
        if (!alarm || this.socketCheck.at < alarm) await this.ctx.storage.setAlarm(this.socketCheck.at);
      }
      if (kv.get<Outbox>("outbox")?.queue.length || [...kv.list({ prefix: "usage:", limit: 1 })].length) {
        this.retryAt = Date.now() + 60_000;
        const alarm = await this.ctx.storage.getAlarm();
        if (!alarm || this.retryAt < alarm) await this.ctx.storage.setAlarm(this.retryAt);
      }
      // A later alarm (including preview expiry) can predate a committed,
      // earlier intent whose registration was interrupted.
      if (this.core.getRuntimeContext().status === "active") {
        await this.core.syncAlarm(await this.ctx.storage.getAlarm());
      }
      this.reads = this.writes = 0;
    });
  }

  async providerBudget(request: Reservation) {
    if (!this.ctx.id.equals(this.env.LIVE_HUB.idFromName(payerName(request.payer)))) return false;
    const storage = this.ctx.storage;
    return updateBudget({
      exec: <T extends Record<string, unknown>>(query: string, ...params: unknown[]) =>
        storage.sql.exec(query, ...params).toArray() as unknown as T[],
      transactionSync: fn => storage.transactionSync(fn),
    }, request, Date.now());
  }

  async fnInvokeRpc(
    context: LiveHubRuntimeContext,
    kind: "query" | "mutation" | "action",
    call: Record<string, unknown>,
    user: LiveUser | null,
    server: boolean,
    baseUrl: string,
  ): Promise<{
    status: number;
    json: string;
    cacheable?: boolean;
    tables?: string[];
    release?: string;
    wsActive?: boolean;
    commitSeq?: number;
  }> {
    const growth = kind === "query" ? 0 : 1;
    try {
      const res = await this.measured(
        context,
        { requests: 1, hubRequests: 1 },
        growth,
        () => this.core.invokeHostedFunctionDirect(context, kind, call, user, server, baseUrl),
        false,
      );
      const wsActive = this.ctx.getWebSockets().length > 0;
      return {
        status: res.status,
        json: res.json,
        ...(res.cacheable !== undefined ? { cacheable: res.cacheable } : {}),
        ...(res.tables !== undefined ? { tables: res.tables } : {}),
        ...(res.release !== undefined ? { release: res.release } : {}),
        ...(res.commitSeq !== undefined ? { commitSeq: res.commitSeq } : {}),
        wsActive,
      };
    } catch (err) {
      if (err instanceof LiveError) {
        return {
          status: err.status,
          json: JSON.stringify({ error: err.code, message: err.message, ...(err.details ?? {}) }),
        };
      }
      throw err;
    }
  }

  async recordEdgeHitsRpc(context: LiveHubRuntimeContext, count: number, flush = false): Promise<void> {
    const n = Math.floor(count);
    if (Number.isFinite(n) && n > 0) {
      await this.measured(
        context,
        { requests: n, hubRequests: n },
        0,
        async () => {
          this.calls += n;
          this.core.recordEdgeCacheHits(n, context);
        },
        false,
      );
    }
    if (flush) {
      await this.batch.flushOpen();
      if (this.pending) {
        try {
          await this.flush();
        } catch {
          // Best-effort flush; alarm retry retains recovery guarantee
        }
      }
    }
  }

  async exportDeploymentRpc(context: LiveHubRuntimeContext): Promise<ExportedDeployment | null> {
    this.core.applyRuntimeContextForRpc(context);
    return this.core.exportDeployment();
  }

  async syncDeploymentRpc(
    context: LiveHubRuntimeContext,
    payload: ExportedDeployment,
  ): Promise<{ ok: true; synced: boolean; release: string }> {
    this.core.applyRuntimeContextForRpc(context);
    return this.core.syncDeployment(payload);
  }

  override async fetch(request: Request): Promise<Response> {
    const path = new URL(request.url).pathname;
    const raw = request.headers.get(INTERNAL_CONTEXT_HEADER);
    if (!raw || request.headers.has("x-durango-live-console-read") || path === "/__live/disconnect")
      return this.execute(request);
    const context = JSON.parse(raw) as LiveHubRuntimeContext;
    if (path === "/__live/obs/refresh-shadow" && request.method === "POST") {
      const { account, projectId, hub } = context;
      if (request.headers.get(INTERNAL_SECRET_AUTHED_HEADER) !== "1" || account?.mode !== "shadow" || context.isAnonymous)
        return new Response(null, { status: 403 });
      // Never charge inventory SQL to an overlapping application request.
      if (this.active) return new Response(null, { status: 409 });
      const snapshot = { database: this.ctx.storage.sql.databaseSize, files: this.core.meteredFileBytes() };
      const result = await meter(this.env, account, { kind: "report", units: {}, snapshot }, projectId + ":" + hub);
      return result ? Response.json(snapshot) : new Response(null, { status: 503 });
    }
    const freeing = request.method === "DELETE" || path === "/__live/jobs/cancel";
    const growth = freeing || request.method === "GET" || /\/(query|get|list|search|ws)$/.test(path)
      ? 0 : 1;
    try {
      return await this.measured(context, {
        requests: 1, hubRequests: 1,
      }, growth, () => this.execute(request), freeing);
    } catch (err) {
      if (err instanceof LiveError) return Response.json({ error: err.code, message: err.message }, { status: err.status });
      throw err;
    }
  }

  private async measured<T>(context: LiveHubRuntimeContext, units: Counters, growth: number,
    run: () => Promise<T>, freeing = false): Promise<T> {
    const { account, projectId, hub } = context;
    if (!account) {
      try {
        return await run();
      } finally {
        if (this.core.hasDirtyTableVersions()) {
          await this.armReads();
        }
      }
    }
    if (this.pending && !freeing && account.mode !== "shadow") {
      try { await this.flush(); }
      catch { throw new LiveError("unavailable", "Account usage temporarily unavailable.", 503); }
    }
    const source = projectId + ":" + hub;
    const preview = account.mode === "shadow";
    const batch = freeing ? undefined : await this.batch.begin(account, source, units, growth);
    // Cursor totals belong to the hub. Drain once across interleaved requests,
    // counting overlapping active time just once.
    if (!this.active++) this.activeSince = Date.now();
    try {
      return await run();
    } finally {
      const now = Date.now();
      const activeMs = Math.max(0, now - this.activeSince);
      this.activeSince = now;
      this.active--;
      try {
        const databaseSize =
          growth === 0 && this.writes === 0 && !this.filesDirty && this.reportedDatabase !== undefined
            ? this.reportedDatabase
            : this.ctx.storage.sql.databaseSize;
        const snapshot = {
          database: databaseSize,
          ...(this.filesDirty && { files: this.core.meteredFileBytes() }),
        };
        this.filesDirty = false;
        const rawReleases = [...this.releases.values()];
        this.releases.clear();
        const releases = preview
          ? rawReleases
          : rawReleases.filter((r) => !this.acknowledgedReleases.has(this.releaseAckKey(account, source, r.day, r.id)));
        const measured: Counters = freeing ? { ...units } : {};
        if (activeMs) measured.activeMs = activeMs;
        if (this.reads) measured.rowsRead = this.reads;
        if (this.writes) measured.rowsWritten = this.writes;
        if (this.calls) measured.calls = this.calls;
        if (this.fileReads) measured.fileReads = this.fileReads;
        if (this.fileWrites) measured.fileWrites = this.fileWrites;
        this.fileReads = this.fileWrites = 0;
        this.calls = this.reads = this.writes = 0;
        // An accounting outage after a committed mutation must never cause the
        // caller to replay it. The next admission fails closed on an outage.
        const delta = { kind: "report" as const, units: measured, snapshot, releases, settled: this.settled.splice(0) };
        const report = batch ? this.batch.finish(batch, delta) : this.settle(account, source, delta);
        if (preview) {
          this.ctx.waitUntil(report);
          if (this.core.hasDirtyTableVersions()) await this.armReads();
        } else {
          await report;
          if (batch?.checkpointed || this.batch.hasOpen() || this.core.hasDirtyTableVersions()) await this.armReads();
        }
      } catch {
        this.filesDirty = true;
        console.error("Usage settlement failed", projectId, hub);
      }
    }
  }

  private async execute(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/__live/ws") {
      try {
        this.core.applyContextFromRequest(request);
        const access = this.core.getRuntimeContext();
        await this.core.ensureAnonymousExpiryAlarm();
        this.core.assertSameAccess(access);
      } catch (error) {
        if (!(error instanceof LiveError)) throw error;
        return Response.json({ error: error.code, message: error.message }, { status: error.status });
      }

      if (request.headers.get("upgrade")?.toLowerCase() !== "websocket") {
        return Response.json(
          { error: "upgrade_required", message: "Expected WebSocket upgrade." },
          { status: 426, headers: { "cache-control": "no-store" } },
        );
      }

      if (!this.core.canAcceptConnection()) {
        const limit = this.core.getLimits().maxConnectionsPerProject;
        return Response.json(
          {
            error: "limit_exceeded",
            message: `Project connection limit reached (max ${limit}).`,
          },
          { status: 429, headers: { "cache-control": "no-store" } },
        );
      }

      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair) as [WebSocket, WebSocket];
      const { user, expiresAt } = parseUserHeader(request.headers.get(INTERNAL_USER_HEADER));
      const attachment = this.core.createAttachment(user, expiresAt);

      const context = this.core.getRuntimeContext();
      const scope = context.projectId + ":ws:" + encodeURIComponent(context.hub);
      const source = scope + ":" + attachment.connId;
      if (context.account) {
        this.socketGeneration++;
        await this.armSockets(context.account, scope, socketInterval);
      }
      await meter(this.env, context.account, { kind: "admit", connect: true }, source);
      try {
        this.core.assertSameAccess(context);
        this.ctx.acceptWebSocket(server);
      } catch (err) {
        await meter(this.env, context.account, { kind: "report", units: {}, snapshot: { sockets: 0 } }, source);
        throw err;
      }
      server.serializeAttachment(attachment);
      socketAttachmentCache.set(server, attachment);
      this.core.onConnect(wrapWebSocket(server));

      const responseHeaders = new Headers();
      const negotiatedSubprotocol = request.headers.get(INTERNAL_SUBPROTOCOL_HEADER);
      if (negotiatedSubprotocol) {
        responseHeaders.set("sec-websocket-protocol", negotiatedSubprotocol);
      }

      return new Response(null, {
        status: 101,
        webSocket: client,
        headers: responseHeaders,
      });
    }

    return this.core.handleRpc(request);
  }

  override async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    try {
      const context = await this.backgroundContext();
      const isWriteRpc =
        typeof message === "string" &&
        message.includes('"rpc_req"') &&
        (message.includes('"mutation"') || message.includes('"action"'));
      const growth = isWriteRpc ? 1 : 0;
      await this.measured(context, { messages: 1 }, growth, async () => {
        this.core.assertSameAccess(context);
        await this.core.onMessage(wrapWebSocket(ws), message);
      });
    } catch {
      ws.close(1013, "Account unavailable or usage limit reached");
    }
  }

  override async webSocketClose(ws: WebSocket, code = 1006, reason = ""): Promise<void> {
    // Hibernatable sockets need an explicit response to a peer's Close
    // frame. Never transmit reserved codes or delay cleanup on a dead peer.
    if (code !== 1006 && ws.readyState !== WebSocket.CLOSED) {
      try {
        if (code === 1005) ws.close();
        else ws.close(code, reason);
      } catch { /* The peer may already have gone away. */ }
    }
    const socket = wrapWebSocket(ws);
    const attachment = socket.getAttachment();
    this.core.onDisconnect(socket);
    socketAttachmentCache.delete(ws);
    socketHandleCache.delete(ws);
    const context = this.core.getRuntimeContext();
    if (attachment && context.account) {
      const scope = attachment.projectId + ":ws:" + encodeURIComponent(context.hub);
      try {
        await meter(this.env, context.account, { kind: "report", units: {}, snapshot: { sockets: 0 } },
          scope + ":" + attachment.connId);
      } catch {
        await this.armSockets(context.account, scope, 60_000);
      }
    }
  }

  override async webSocketError(ws: WebSocket): Promise<void> {
    await this.webSocketClose(ws);
  }

  private async backgroundContext() {
    const prior = this.core.getRuntimeContext();
    if (prior.isAnonymous || Date.now() - this.refreshedAt < 60_000) return prior;
    if (!this.env.DURANGO_CONTROL_PLANE_URL && !this.env.DURANGO_LIVE_STATIC_PROJECTS_JSON) return prior;
    const project = await getProjectConfig(prior.projectSlug, this.env, { bypassCache: true });
    if (!project || project.id !== prior.projectId || project.status !== "active")
      throw new LiveError("project_suspended", "Inactive project.");
    if (prior === this.core.getRuntimeContext()) this.core.setRuntimeContext(buildRuntimeContext(project, prior.hub));
    this.refreshedAt = Date.now();
    return this.core.getRuntimeContext();
  }

  override async alarm(): Promise<void> {
    try {
      const check = this.socketCheck;
      if (check && check.at <= Date.now()) await this.repairSockets(check);
      if (this.retryAt || check || this.readWake) {
        if (this.readWake && this.readWake <= Date.now()) {
          this.readWake = 0;
          this.core.flushDeferredObservability();
          await this.batch.flushOpen();
        }
        if (this.retryAt) await this.flush();
        const due = await this.core.syncAlarm();
        if (due === null || due > Date.now()) return;
      }
      this.core.flushDeferredObservability();
      const context = await this.backgroundContext();
      await this.measured(context, { hubRequests: 1 }, 0, async () => {
        this.core.assertSameAccess(context);
        return this.core.runAlarm();
      });
    } catch (error) {
      if (error instanceof LiveError && error.code === "project_suspended") return;
      await this.scheduleAlarm(Date.now() + 900_000);
    }
  }
}
