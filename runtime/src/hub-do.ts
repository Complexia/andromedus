import { scopedStreamTimer } from "./stream-timing";
import { sessionSocketStamp } from "./session-grants";
import { canResumeConfig, REFRESH_MS, SocketRefresh } from "./socket-refresh";
import { hubMetrics, type HubTiming } from "./preview-timing";
import { payerName, updateBudget, type Reservation } from "./payer-budget";
import { enqueueShard } from "./workflow-shard";
import { provider } from "./capabilities";
import { functionsDisabled, previewsDisabled } from "./hosted-budgets";
import { ReadCheckpoint } from "./read-checkpoint";
import { UsageBatch } from "./usage-batch";
import { meter, type Counters, type MeterRequest, type Operation, type UsageAccount } from "./account-usage";
import { DurableObject, env as currentEnv, withEnv } from "cloudflare:workers";
import { PREVIEW_HEADER, PreviewAccess } from "./preview-access";
import { buildRuntimeContext, getProjectConfig } from "./config-store";
import {
  decodeWsFrame,
  estimateSqlRowBytes,
  isBackendRelease,
  isInternalBookkeepingSql,
  isWriteWsFrame,
  MAX_DB_QUERY_RESULT_BYTES,
  StandaloneLiveHubCore,
  type ExportedDeployment,
  type LiveSocketHandle,
  type StandaloneSocketAttachment,
} from "./hub-core";
import {
  INTERNAL_BASE_URL_HEADER,
  INTERNAL_CONSOLE_OBSERVER_HEADER,
  INTERNAL_CONTEXT_HEADER,
  INTERNAL_SECRET_AUTHED_HEADER,
  INTERNAL_SUBPROTOCOL_HEADER,
  type LiveHubRuntimeContext,
  type LiveProjectConfig,
  INTERNAL_USER_HEADER,
  LiveError,
  type LiveEnv,
  type LiveUser,
} from "./types";

// withEnv scopes this private marker to the release's async call chain, even
// when another request is awaiting I/O on the same Durable Object.
const releaseScope = Symbol("backend release");

const socketAttachmentCache = new WeakMap<WebSocket, StandaloneSocketAttachment>();
const socketHandleCache = new WeakMap<WebSocket, LiveSocketHandle>();

function wrapWebSocket(ws: WebSocket): LiveSocketHandle {
  let handle = socketHandleCache.get(ws);
  if (handle) return handle;
  handle = {
    send: (data) => {
      if (typeof data !== "string" && ws.bufferedAmount > 65536) return false;
      ws.send(data);
    },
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
      ws.serializeAttachment(attachment);
      socketAttachmentCache.set(ws, attachment);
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
const socketInterval = 6 * 60 * 60_000;
const socketGrace = 10_000;
const socketRetry = socketGrace + 5_000;

type Outbox = { last: number; queue: MeterRequest[] };

export class DurangoLiveHub extends DurableObject<LiveEnv> {
  private reads = 0;
  private writes = 0;
  private filesDirty = true;
  private reportedDatabase?: number;
  private active = 0;
  private get billingActive() {
    return this.active > 0 && !(currentEnv as { [releaseScope]?: boolean })[releaseScope];
  }
  private activeSince = 0;
  private refreshedAt = -Infinity;
  private refreshRequired = false;
  private readonly socketRefresh = new SocketRefresh<LiveHubRuntimeContext>();
  private calls = 0;
  private fileReads = 0;
  private fileWrites = 0;
  private settled: string[] = [];
  private sending?: Promise<void>;
  private retryAt = 0;
  private readWake = 0;
  private socketCheck?: SocketCheck;
  private socketGeneration = 0;
  private admittingSockets = 0;

  private async scheduleAlarm(business?: number) {
    const next = Math.min(business ?? Infinity, this.readWake || Infinity, this.retryAt || Infinity, this.socketCheck?.at ?? Infinity);
    if (Number.isFinite(next)) await this.ctx.storage.setAlarm(next);
    else await this.ctx.storage.deleteAlarm();
  }

  private async armReads() {
    // A parked socket may go hot again. Its regular settlement deadline
    // can precede the existing wake alarm by tens of seconds.
    const batchDue = this.batch.nextFlushAt();
    if (this.readWake && (batchDue === null || this.readWake <= batchDue)) return;
    const now = Date.now();
    const at = this.readWake = batchDue !== null ? Math.max(now + 300, batchDue) : now + 300;
    try {
      const alarm = await this.ctx.storage.getAlarm();
      if (!alarm || alarm > at) await this.ctx.storage.setAlarm(at);
    } catch {
      this.readWake = 0;
      this.core.flushDeferredObservability("idle");
      await this.batch.flushOpen();
    }
  }

  private async armSockets(account: UsageAccount, source: string, delay: number) {
    const now = Date.now();
    const at = now + delay;
    // A repair already in progress took its snapshot before a new retry.
    // Ordinary admissions must never push an overdue repair back six hours.
    if (this.socketCheck && this.socketCheck.at <= at && this.socketCheck.source === source &&
        this.socketCheck.account.mode === account.mode && this.socketCheck.account.owner === account.owner &&
        (delay === socketInterval || this.socketCheck.at > now)) return;
    this.socketCheck = { account, source, at };
    this.ctx.storage.kv.put("socketCheck", this.socketCheck);
    const wake = await this.ctx.storage.getAlarm();
    if (!wake || at < wake) await this.ctx.storage.setAlarm(at);
  }

  private async repairSockets(check: SocketCheck) {
    const generation = this.socketGeneration;
    const admitting = this.admittingSockets > 0;
    const before = Date.now();
    const active: string[] = [];
    for (const ws of this.ctx.getWebSockets()) {
      const attachment = wrapWebSocket(ws).getAttachment();
      if (attachment && !attachment.consoleObserver && ws.readyState === WebSocket.OPEN) active.push(attachment.connId);
    }
    let failed = false;
    try {
      const result = await meter(this.env, check.account, { kind: "sockets", active, before: before - socketGrace }, check.source);
      failed = !!result?.socketsPending;
    } catch { failed = true; }
    if (this.socketCheck !== check) return;
    this.socketCheck = undefined;
    const changed = admitting || generation !== this.socketGeneration;
    if (failed || active.length || changed)
      await this.armSockets(check.account, check.source, failed ? 60_000 : changed ? socketRetry : socketInterval);
    else this.ctx.storage.kv.delete("socketCheck");
  }

  private pending = true;
  private readonly checkpoint: ReadCheckpoint;
  private batch = new UsageBatch(
    async (account, source, op) => await meter(this.env, account, op, source) ?? {},
    async (account, source, report, coldRead, hasCheckpoint) => { await this.settle(account, source, report, coldRead, hasCheckpoint); },
    // Let armReads() durable alarms settle idle windows so the DO can hibernate immediately ($0 idle GB-s).
    () => {},
    Date.now,
    (account, source, report) => !this.pending && this.checkpoint.save(account, source, report, this.reportedDatabase),
    (account, source, report) => !this.pending && this.checkpoint.isAcknowledged(account, source, report),
    {
      park: read => !this.pending && this.checkpoint.park(read, this.reportedDatabase),
      consume: read => this.checkpoint.consume(read),
    },
    work => this.ctx.waitUntil(work),
    (account, source, report) => !this.pending && this.checkpoint.saveGrowth(account, source, report),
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

  private async settle(account: UsageAccount, source: string, op: Extract<Operation, { kind: "report" }>, coldRead = false, hasCheckpoint = false) {
    if (account.mode === "shadow") return meter(this.env, account, op, source);
    // Unchanged reads can settle with the window itself as a one-use receipt.
    // Persist on failure only. A crash before delivery loses the unbilled tail.
    if (op.window && !hasCheckpoint && !this.pending && !op.settled?.length && !op.releases?.length &&
        !op.units.rowsWritten && !op.units.fileWrites && !op.units.calls &&
        op.snapshot?.files === undefined && op.snapshot?.database === this.reportedDatabase) {
      op = { ...op, direct: true, snapshot: undefined };
      try {
        await meter(this.env, account, op, source);
        return;
      } catch { /* Queue the same single-use receipt for recovery. */ }
    }
    this.ctx.storage.transactionSync(() => {
      if (hasCheckpoint && op.snapshot?.database !== undefined)
        op = { ...op, snapshot: { ...op.snapshot, database: this.ctx.storage.sql.databaseSize } };
      this.enqueueReport(account, source, op);
      if (op.window && hasCheckpoint) this.checkpoint.discard(op.window);
    });
    this.pending = true;
    // The output gate commits the existing FIFO write before delivering the
    // response. Keep the same send, retry alarm and next-admission barrier.
    // Direct receipts above still wait for acknowledgement or durable fallback.
    if (coldRead && !op.settled?.length && !op.units.rowsWritten && !op.units.fileWrites) {
      this.ctx.waitUntil(this.flush().catch(() => { this.filesDirty = true; }));
    } else {
      await this.flush();
    }
  }
  // Run inside the same transaction as retiring any previous checkpoint.
  private enqueueReport(account: UsageAccount, source: string, op: Extract<Operation, { kind: "report" }>) {
    const kv = this.ctx.storage.kv;
    const outbox = kv.get<Outbox>("outbox") ?? { last: kv.get<number>("lastSequence") ?? 0, queue: [] };
    const sequence = outbox.last = Math.max(Date.now() * 1000, outbox.last + 1);
    outbox.queue.push({ account, source, op: { ...op, sequence } });
    kv.put("outbox", outbox);
  }

  private releases = new Map<string, { day: number; id: string }>();

  private measure(query: string, cursor: { rowsRead: number; rowsWritten: number }) {
    if (cursor.rowsWritten && /_live_storage_/.test(query)) this.filesDirty = true;
    // Service bookkeeping and console logging are not customer database writes.
    if (!this.billingActive || isInternalBookkeepingSql(query)) return;
    this.reads += cursor.rowsRead;
    this.writes += cursor.rowsWritten;
  }

  protected execMeasured<T extends Record<string, unknown>>(query: string, ...params: unknown[]): T[] {
    const cursor = this.ctx.storage.sql.exec(query, ...params);
    const rows = cursor.toArray();
    this.measure(query, cursor);
    return rows as unknown as T[];
  }

  private readonly hubCore: StandaloneLiveHubCore;
  private initialized = false;

  private get core(): StandaloneLiveHubCore {
    if (!this.initialized) {
      this.hubCore.initSchema();
      this.initialized = true;
    }
    return this.hubCore;
  }

  constructor(ctx: DurableObjectState, env: LiveEnv) {
    super(ctx, env);
    this.sampleStream = scopedStreamTimer(env);
    this.checkpoint = new ReadCheckpoint(ctx.storage.kv, 16);
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    this.hubCore = new StandaloneLiveHubCore({
      deferObservability: true,
      onFile: op => { if (this.billingActive) op === "read" ? this.fileReads++ : this.fileWrites++; },
      reserveFile: async bytes => {
        const { account, projectId, hub, unmetered } = this.core.getRuntimeContext();
        if (!account || unmetered || account.mode === "shadow") return () => {};
        const id = crypto.randomUUID();
        await meter(this.env, account, { kind: "reserve", id, bytes }, projectId + ":" + hub);
        return () => { this.settled.push(id); this.filesDirty = true; };
      },
      onIsolate: release => {
        if (!this.billingActive) return;
        this.calls++;
        const day = Math.floor(Date.now() / 86_400_000);
        this.releases.set(day + ":" + release, { day, id: release });
      },
      sql: {
        exec: <T extends Record<string, unknown>>(query: string, ...params: unknown[]) =>
          this.execMeasured<T>(query, ...params),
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
      computeTail: release => {
        const { ComputeTail } = (ctx.exports ?? {}) as { ComputeTail?: (options: { props: { project: string; release: string } }) => Fetcher };
        return ComputeTail?.({ props: { project: this.core.getRuntimeContext().projectId, release } });
      },
      provider: provider(env),
      shard: (project,...args) => enqueueShard(env,project.projectSlug,project.projectId,...args),
      disabled: project => functionsDisabled(env) || previewsDisabled(env,project),
      refreshContext: async ({ projectSlug, hub }) => {
        const project = await getProjectConfig(projectSlug, env, { bypassCache: true });
        return project && buildRuntimeContext(project, hub);
      },
    });
    this.ctx.blockConcurrencyWhile(async () => {
      // A purge enumerates every possible shard. On a pristine object leave
      // schema creation to first use. Existing objects must recover before
      // accepting any work, including alarms and hibernating sockets.
      if (new.target === DurangoLiveHub &&
          !ctx.storage.sql.exec("SELECT 1 FROM sqlite_master WHERE type='table' AND name NOT GLOB '_cf_*' LIMIT 1").toArray().length &&
          ![...ctx.storage.kv.list({ limit: 1 })].length && !ctx.getWebSockets().length &&
          await ctx.storage.getAlarm() === null) return;
      const core = this.core;
      this.ctx.storage.transactionSync(() => this.checkpoint.recover(
        read => this.batch.resume(read),
        // A delete can bypass admission. Queue a fresh measurement after
        // any older reports instead of reviving a stale size on restart.
        (account, source, op) => this.enqueueReport(account, source, {
          ...op, direct: false, snapshot: { database: this.ctx.storage.sql.databaseSize },
        }),
      ));
      if (this.batch.hasOpen()) await this.armReads();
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
      if (core.getRuntimeContext().status === "active") {
        await core.syncAlarm(await this.ctx.storage.getAlarm());
      }
      this.reads = this.writes = 0;
    });
  }

  private payerSql?: {
    exec: <T extends Record<string, unknown>>(query: string, ...params: unknown[]) => T[];
    transactionSync: <T>(fn: () => T) => T;
  };

  async providerBudget(request: Reservation) {
    if (!this.ctx.id.equals(this.env.LIVE_HUB.idFromName(payerName(request.payer)))) return false;
    if (!this.payerSql) {
      const storage = this.ctx.storage;
      this.payerSql = {
        exec: <T extends Record<string, unknown>>(query: string, ...params: unknown[]) =>
          storage.sql.exec(query, ...params).toArray() as unknown as T[],
        transactionSync: fn => storage.transactionSync(fn),
      };
    }
    return updateBudget(this.payerSql, request, Date.now());
  }

  private readonly previewAccess = new PreviewAccess(Date.now, {
    read: () => this.ctx.storage.kv.get<string | false>("previewPolicyV1"),
    write: value => this.ctx.storage.kv.put("previewPolicyV1", value),
  });

  async retirePreviewRpc() {
    this.previewAccess.retire();
    await this.ctx.storage.sync();
    return true;
  }

  async previewConfigRpc(slug: string) {
    return this.previewAccess.resolveRoute(slug);
  }

  async previewInvokeRpc(
    project: LiveProjectConfig,
    kind: "query" | "compute" | "mutation" | "action",
    call: Record<string, unknown>,
    user: LiveUser | null,
    server: boolean,
    baseUrl: string,
    inlineJson = false,
    trace = false,
  ): Promise<Response | { status: number; json: string; timing?: HubTiming }> {
    const timing: HubTiming | undefined = trace ? { source: "lookup", access: 0, execution: 0 } : undefined;
    const start = timing ? Date.now() : 0;
    try {
      const epoch = await this.previewAccess.verify(
        project,
        () => getProjectConfig(project.slug, this.env, { bypassCache: true }),
        kind === "compute" && (call.op === "configure" || call.op === "usage"),
        timing,
      );
      const verified = timing ? Date.now() : 0;
      this.previewAccess.assertCurrent(epoch);
      const context = buildRuntimeContext(project, "global");
      // The router skips result caching for these calls.
      try {
        const result = await this.measured(
          context, { requests: 1, hubRequests: 1 }, kind === "query" ? 0 : 1,
          () => kind !== "compute"
            ? this.core.invokeHostedFunctionDirect(context, kind, call, user, server, baseUrl)
            : this.core.invokeComputeDirect(context, call, user, server),
        );
        if (timing) {
          timing.access = verified - start;
          timing.execution = Date.now() - verified;
        }
        if (inlineJson && result.json.length <= 32 * 1024) return { status: result.status, json: result.json, timing };
        const response = new Response(result.json, { status: result.status, headers: { "content-type": "application/json" } });
        if (timing && response.ok) response.headers.set("server-timing", hubMetrics(timing));
        return response;
      } finally {
        this.previewAccess.assertCurrent(epoch);
      }
    } catch (error) {
      if (!(error instanceof LiveError)) throw error;
      return Response.json({ error: error.code, message: error.message, ...(error.details ?? {}) }, { status: error.status });
    }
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
    needsDeployment?: true;
    cacheable?: boolean;
    edgeCache?: { ttlSec: number; swrSec?: number };
    tables?: string[];
    release?: string;
    wsActive?: boolean;
    commitSeq?: number;
  }> {
    if (this.core.needsShardDeployment(context)) {
      return {
        status: 404, needsDeployment: true,
        json: JSON.stringify({ error: "not_found", message: "No executable deployment found." }),
      };
    }
    const growth = kind === "query" ? 0 : 1;
    try {
      const res = await this.measured(
        context,
        { requests: 1, hubRequests: 1 },
        growth,
        () => this.core.invokeHostedFunctionDirect(context, kind, call, user, server, baseUrl),
        false, kind === "query",
      );
      const wsActive = this.ctx
        .getWebSockets()
        .some((ws) => !wrapWebSocket(ws).getAttachment()?.consoleObserver);
      return {
        status: res.status,
        json: res.json,
        ...(res.cacheable !== undefined ? { cacheable: res.cacheable } : {}),
        ...(res.edgeCache ? { edgeCache: res.edgeCache } : {}),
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
      this.core.flushDeferredObservability("idle");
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

  private releaseOperation<T>(run: () => T): T {
    return withEnv({ ...this.env, [releaseScope]: true }, run) as T;
  }

  async getDeploymentReleaseRpc(
    context: LiveHubRuntimeContext,
  ): Promise<{ release: string; deploymentEpoch: number } | null> {
    return this.releaseOperation(() => {
      this.core.applyRuntimeContextForRpc(context);
      return this.core.getDeploymentRelease();
    });
  }

  async exportDeploymentRpc(context: LiveHubRuntimeContext): Promise<ExportedDeployment | null> {
    return this.releaseOperation(() => {
      this.core.applyRuntimeContextForRpc(context);
      return this.core.exportDeployment();
    });
  }

  async syncDeploymentRpc(
    context: LiveHubRuntimeContext,
    payload: ExportedDeployment,
  ): Promise<{ ok: true; synced: boolean; release: string; deploymentEpoch?: number; stale?: boolean }> {
    return this.releaseOperation(() => {
      this.core.applyRuntimeContextForRpc(context);
      return this.core.syncDeployment(payload);
    });
  }

  override async fetch(request: Request): Promise<Response> {
    const path = new URL(request.url).pathname;
    if (path === "/__live/disconnect" || path === "/__live/purge") {
      this.previewAccess.disconnect();
    }
    if (!this.initialized && path === "/__live/purge" && request.method === "POST") {
      return Response.json({ purged: true, empty: true, closedSockets: 0, deletedR2Objects: 0 });
    }
    if (isBackendRelease(request, path)) {
      // Scope the entire operation, including storage inventory at settlement.
      return this.releaseOperation(() => this.fetchHub(request, path, true));
    }
    return this.fetchHub(request, path, false);
  }

  private async fetchHub(request: Request, path: string, release: boolean): Promise<Response> {
    const raw = request.headers.get(INTERNAL_CONTEXT_HEADER);
    if (!raw || request.headers.has("x-durango-live-console-read") || path === "/__live/disconnect")
      return this.execute(request);
    const context = JSON.parse(raw) as LiveHubRuntimeContext;
    if (path === "/__live/obs/refresh-shadow" && request.method === "POST") {
      const { account, projectId, hub, unmetered } = context;
      if (request.headers.get(INTERNAL_SECRET_AUTHED_HEADER) !== "1" || unmetered || account?.mode !== "shadow" || context.isAnonymous)
        return new Response(null, { status: 403 });
      // Never charge inventory SQL to an overlapping application request.
      if (this.active) return new Response(null, { status: 409 });
      const snapshot = { database: this.ctx.storage.sql.databaseSize, files: this.core.meteredFileBytes() };
      const result = await meter(this.env, account, { kind: "report", units: {}, snapshot }, projectId + ":" + hub);
      return result ? Response.json(snapshot) : new Response(null, { status: 503 });
    }
    if (request.method === "POST" && (path === "/__live/fn/query" ||
        path === "/__live/fn/mutation" || path === "/__live/fn/action") &&
        this.core.needsShardDeployment(context)) {
      return Response.json({ error: "not_found", message: "No executable deployment found." },
        { status: 404, headers: { "x-live-needs-deployment": "1" } });
    }
    const freeing = request.method === "DELETE" || path === "/__live/jobs/cancel";
    const growth = freeing || request.method === "GET" || /\/(query|get|list|search|ws)$/.test(path)
      ? 0 : 1;
    try {
      const units = release ? null : { requests: 1, hubRequests: 1 };
      return await this.measured(context, units, growth, () => this.execute(request), freeing, false, undefined, path === "/__live/ws");
    } catch (err) {
      if (err instanceof LiveError) return Response.json({ error: err.code, message: err.message }, { status: err.status });
      throw err;
    }
  }

  protected async measured<T>(context: LiveHubRuntimeContext, units: Counters | null, growth: number,
    run: () => Promise<T>, freeing = false, query = false, socketRead?: string, upgrade = false): Promise<T> {
    const { account, projectId, hub, unmetered } = context;
    if (!account || unmetered) {
      try {
        return await run();
      } finally {
        if (this.core.hasPendingDeferredFlush()) {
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
    // Releases still require admission, storage capacity and a fresh size
    // snapshot. They neither start a billable interval nor drain other calls.
    const batch = freeing ? undefined : await this.batch.begin(account, source, units ?? {}, growth, socketRead, upgrade);
    // Cursor totals belong to the hub. Drain once across interleaved requests,
    // counting overlapping active time just once.
    if (units && !this.active++) this.activeSince = Date.now();
    try {
      return await run();
    } finally {
      const measured: Counters = freeing ? { ...units } : {};
      if (units) {
        const now = Date.now();
        const activeMs = Math.max(0, now - this.activeSince);
        if (activeMs) measured.activeMs = activeMs;
        this.activeSince = now;
        this.active--;
      }
      try {
        const databaseSize =
          growth === 0 && !batch?.database && this.writes === 0 && !this.filesDirty && this.reportedDatabase !== undefined
            ? this.reportedDatabase
            : this.ctx.storage.sql.databaseSize;
        const snapshot = {
          database: databaseSize,
          ...(this.filesDirty && { files: this.core.meteredFileBytes() }),
        };
        this.filesDirty = false;
        const releases = units ? [...this.releases.values()] : [];
        if (units) {
          this.releases.clear();
          if (this.reads) measured.rowsRead = this.reads;
          if (this.writes) measured.rowsWritten = this.writes;
          if (this.calls) measured.calls = this.calls;
          if (this.fileReads) measured.fileReads = this.fileReads;
          if (this.fileWrites) measured.fileWrites = this.fileWrites;
          this.fileReads = this.fileWrites = 0;
          this.calls = this.reads = this.writes = 0;
        }
        // An accounting outage after a committed mutation must never cause the
        // caller to replay it. The next admission fails closed on an outage.
        const delta = { kind: "report" as const, units: measured, snapshot, releases, settled: units ? this.settled.splice(0) : [] };
        const report = batch ? this.batch.finish(batch, delta, query, socketRead) : this.settle(account, source, delta);
        if (preview) {
          this.ctx.waitUntil(report);
          if (this.core.hasPendingDeferredFlush()) await this.armReads();
        } else {
          await report;
          if (batch?.checkpointed || this.batch.hasOpen() || this.core.hasPendingDeferredFlush()) await this.armReads();
        }
      } catch {
        this.filesDirty = true;
        console.error("Usage settlement failed", projectId, hub);
      }
    }
  }

  // Called synchronously with accept after async admission has finished.
  protected authorizeSocket?(_ws: WebSocket, _attachment: StandaloneSocketAttachment): void;

  protected stopDelivery(ws: WebSocket) {
    // Topic indexes can retain the handle until webSocketClose runs.
    const handle = socketHandleCache.get(ws);
    if (handle) handle.send = () => { throw new Error("Socket retired"); };
  }

  private async execute(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/__live/ws") {
      let epoch: number | undefined;
      let sessionStamp: string | undefined;
      const { user, expiresAt } = parseUserHeader(request.headers.get(INTERNAL_USER_HEADER));
      const consoleObserver = request.headers.get(INTERNAL_CONSOLE_OBSERVER_HEADER) === "1";
      try {
        const raw = request.headers.get(PREVIEW_HEADER);
        if (raw) {
          const project = JSON.parse(raw) as LiveProjectConfig;
          epoch = await this.previewAccess.verify(project,
            () => getProjectConfig(project.slug, this.env, { bypassCache: true }));
          this.previewAccess.assertCurrent(epoch);
        }
        this.core.applyContextFromRequest(request);
        const access = this.core.getRuntimeContext();
        if (user && !consoleObserver && !user.claims?.andromedusStream)
          sessionStamp = await sessionSocketStamp(access);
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

      if (!this.core.canAcceptConnection({ consoleObserver })) {
        const limit = this.core.getLimits().maxConnectionsPerProject;
        return Response.json(
          {
            error: "limit_exceeded",
            message: consoleObserver
              ? "Console observer connection limit reached."
              : `Project connection limit reached (max ${limit}).`,
          },
          { status: 429, headers: { "cache-control": "no-store" } },
        );
      }

      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair) as [WebSocket, WebSocket];
      const baseUrl = request.headers.get(INTERNAL_BASE_URL_HEADER) ?? undefined;
      const attachment = this.core.createAttachment(user, expiresAt, baseUrl, { consoleObserver });
      if (sessionStamp) attachment.sessionStamp = sessionStamp;

      const context = this.core.getRuntimeContext();
      const scope = context.projectId + ":ws:" + encodeURIComponent(context.hub);
      const source = scope + ":" + attachment.connId;
      const meterAccount = consoleObserver || context.unmetered ? undefined : context.account;
      if (meterAccount) {
        this.socketGeneration++;
        this.admittingSockets++;
        try {
          await this.armSockets(meterAccount, scope, socketInterval);
          await meter(this.env, meterAccount, { kind: "admit", connect: true }, source);
        } catch (error) {
          // A lost admission reply can leave a reservation without a socket.
          if (!(error instanceof LiveError && error.status === 429))
            await this.armSockets(meterAccount, scope, socketRetry);
          throw error;
        } finally {
          this.admittingSockets--;
        }
      }
      try {
        this.core.assertSameAccess(context);
        if (epoch !== undefined) this.previewAccess.assertCurrent(epoch);
        this.authorizeSocket?.(server, attachment);
        this.ctx.acceptWebSocket(server);
      } catch (err) {
        if (meterAccount) {
          try {
            await meter(this.env, meterAccount, { kind: "report", units: {}, snapshot: { sockets: 0 } }, source);
          } catch {
            await this.armSockets(meterAccount, scope, socketRetry);
          }
        }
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
    await this.dispatchWebSocketMessage(ws, message);
  }

  private binaryArrival = 0;
  private readonly sampleStream: ReturnType<typeof scopedStreamTimer>;

  protected async dispatchWebSocketMessage(
    ws: WebSocket,
    message: string | ArrayBuffer,
    preDecoded?: ReturnType<typeof decodeWsFrame>,
  ): Promise<void> {
    let probe: import("./stream-relay").StreamProbe | undefined;
    try {
      const socket = wrapWebSocket(ws);
      const attachment = socket.getAttachment();
      if (typeof message !== "string") probe = this.sampleStream?.(ws, attachment);
      if (attachment?.consoleObserver) {
        const context = this.core.getRuntimeContext();
        const decoded = preDecoded ?? decodeWsFrame(message, context.limits.maxPayloadBytes);
        await this.core.onMessage(socket, message, decoded);
        return;
      }
      const received = Date.now();
      const arrival = typeof message === "string" ? undefined : ++this.binaryArrival;
      const context = await this.backgroundContext(socket, attachment);
      const decoded = preDecoded ?? decodeWsFrame(message, context.limits.maxPayloadBytes);
      probe?.context();
      const growth = isWriteWsFrame(decoded) ? 1 : 0;
      const current = socket.getAttachment();
      const socketRead = decoded.ok && decoded.kind === "json" && decoded.msg.type === "rpc_req" &&
        decoded.msg.kind === "query" && current && canResumeConfig(context, current, Date.now())
        ? current.connId + ":" + context.configVersion : undefined;
      await this.measured(context, { messages: 1 }, growth, async () => {
        this.core.assertSameAccess(context);
        if (this.refreshRequired) throw new LiveError("project_suspended", "Inactive project.");
        probe?.admitted();
        await this.core.onMessage(socket, message, decoded, received, arrival, probe);
      }, false, false, socketRead);
    } catch {
      probe?.finish("rejected");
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
    if (attachment && !attachment.consoleObserver && context.account && !context.unmetered) {
      const scope = attachment.projectId + ":ws:" + encodeURIComponent(context.hub);
      try {
        await this.batch.closeSocket(attachment.connId + ":" + context.configVersion);
        const generation = this.socketGeneration;
        const result = await meter(this.env, context.account, { kind: "report", units: {}, snapshot: { sockets: 0 } },
          scope + ":" + attachment.connId);
        // A successful close acknowledges only this socket. A previous close
        // may have been lost, or another admission may still be in flight.
        const hasOpen = this.ctx.getWebSockets().some((peer) => {
          if (peer === ws || peer.readyState !== WebSocket.OPEN) return false;
          const peerAtt = wrapWebSocket(peer).getAttachment();
          return !!peerAtt && !peerAtt.consoleObserver;
        });
        if (hasOpen) return;
        if (result?.socketsPending !== false || this.admittingSockets || generation !== this.socketGeneration) {
          await this.armSockets(context.account, scope, socketRetry);
        } else if (this.socketCheck?.source === scope) {
          this.socketCheck = undefined;
          this.ctx.storage.kv.delete("socketCheck");
          await this.core.syncAlarm();
        }
      } catch {
        await this.armSockets(context.account, scope, socketRetry);
      }
    }
  }

  override async webSocketError(ws: WebSocket): Promise<void> {
    await this.webSocketClose(ws);
  }

  private async backgroundContext(socket?: LiveSocketHandle, attachment?: StandaloneSocketAttachment | null) {
    const prior = this.core.getRuntimeContext();
    const now = Date.now();
    if (prior.isAnonymous) return prior;
    const age = now - this.refreshedAt;
    if (!this.refreshRequired && age >= 0 && age < REFRESH_MS) {
      if (socket && age >= REFRESH_MS - 2_000) {
        const refresh = this.socketRefresh.warm(prior, age, () =>
          this.refreshSocketContext(prior, now, socket, attachment));
        if (refresh) this.ctx.waitUntil(refresh);
      }
      return prior;
    }
    // A hibernation stamp remains local to one socket. A known suspension
    // invalidates even a still-fresh stamp.
    if (!this.refreshRequired && attachment?.configCheck && canResumeConfig(prior, attachment, now)) return prior;
    if (!this.env.DURANGO_CONTROL_PLANE_URL && !this.env.DURANGO_LIVE_STATIC_PROJECTS_JSON) return prior;
    return this.socketRefresh.get(prior, () => this.refreshSocketContext(prior, now, socket, attachment));
  }

  private async refreshSocketContext(prior: LiveHubRuntimeContext, started: number,
    socket?: LiveSocketHandle, attachment?: StandaloneSocketAttachment | null) {
    const project = await getProjectConfig(prior.projectSlug, this.env, { bypassCache: true });
    if (!project || project.id !== prior.projectId || project.status !== "active") {
      if (prior === this.core.getRuntimeContext()) this.refreshRequired = true;
      throw new LiveError("project_suspended", "Inactive project.");
    }
    if (Date.now() - started >= REFRESH_MS)
      throw new LiveError("unavailable", "Project check timed out.", 503);
    if (prior === this.core.getRuntimeContext()) {
      this.core.setRuntimeContext(buildRuntimeContext(project, prior.hub));
      this.refreshedAt = started;
      this.refreshRequired = false;
      const current = this.core.getRuntimeContext();
      if (socket && attachment && current.configVersion && current.account && !current.protectedApp &&
          !current.isAnonymous && !current.expiresAt && !current.hub.startsWith("scoped-")) {
        const configCheck = { at: this.refreshedAt, version: current.configVersion, revision: current.account.revision };
        // A full attachment or a closing socket must not break delivery.
        if (socket.getAttachment() === attachment) {
          try { socket.setAttachment({ ...attachment, configCheck }); } catch { /* refresh on next wake */ }
        }
      }
    }
    return this.core.getRuntimeContext();
  }

  override async alarm(): Promise<void> {
    try {
      const check = this.socketCheck;
      if (check && check.at <= Date.now()) await this.repairSockets(check);
      if (this.retryAt || check || this.readWake) {
        if (this.readWake && this.readWake <= Date.now()) {
          this.readWake = 0;
          const batchClosed = await this.batch.flushIfDue();
          if (batchClosed) {
            this.core.flushDeferredObservability("idle");
          } else {
            const nextDue = this.batch.nextFlushAt();
            if (nextDue !== null) {
              this.readWake = Math.max(Date.now() + 1_000, nextDue);
            }
          }
        }
        if (this.retryAt) await this.flush();
        const due = await this.core.syncAlarm();
        if (due === null || due > Date.now()) return;
      }
      this.core.flushDeferredObservability("idle");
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
