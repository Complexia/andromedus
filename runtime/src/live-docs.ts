import { documentExpiry } from "./docs-routes";
import { DurableObject } from "cloudflare:workers";
import { meter, type Counters, type UsageAccount } from "./account-usage";
import { buildRuntimeContext, getProjectConfig } from "./config-store";
import { DOC_CLOSE, DOC_MAX_BYTES, DOC_MAX_MESSAGE_BYTES, DocEngine, parseDocOps, type DocPeer } from "./doc-engine";
import { DocJournal } from "./doc-journal";
import {
  codeToStatus, INTERNAL_CONTEXT_HEADER, INTERNAL_SUBPROTOCOL_HEADER, INTERNAL_USER_HEADER, LiveError,
  type LiveEnv, type LiveHubRuntimeContext, type LiveUser,
} from "./types";

// Live documents. One object holds a space of documents in memory, applies
// changes as they arrive and writes them together about once a second, so
// the cost follows time, not the number of changes. See doc-engine.ts for
// the rules and doc-journal.ts for storage.

const MAX_SOCKETS = 2000;
const MAX_LOADED_BYTES = 24 * 1024 * 1024;
const SETTLE_MS = 10_000;
const REFRESH_MS = 60_000;
const SOCKET_CHECK_MS = 15 * 60_000;
/** Messages a second, and how many can arrive at once. 32 KiB counts as one. */
const RATE = 40, BURST = 120;

/** What outlives the memory of this object. Secrets stay out of it. */
type Context = Pick<LiveHubRuntimeContext, "projectId" | "projectSlug" | "hub" | "configVersion" | "isAnonymous" | "protectedApp" | "expiresAt" | "unmetered"> & {
  account?: UsageAccount; status: string; monthlyEvents: number; maxStorageBytes: number; maxConnections: number;
};
type Attachment = Pick<DocPeer, "doc" | "user" | "write" | "clients" | "expiresAt"> & { id: string };

export type DocsRequest = { id?: string; ops?: unknown; prefix?: string; after?: string; limit?: number };

export class LiveDocs extends DurableObject<LiveEnv> {
  private context?: Context;
  private engine!: DocEngine;
  private journal!: DocJournal;
  private peers = new Map<WebSocket, DocPeer & { id: string }>();
  /** Connections that outlived the memory of this object, by document. */
  private waiting = new Map<string, DocPeer[]>();
  private buckets = new WeakMap<WebSocket, { tokens: number; at: number }>();
  private saves: { resolve(): void; reject(error: unknown): void }[] = [];

  private usage: Counters = {};
  private events = 0;
  private activeSince?: number;
  private settledAt = 0;
  private settleTimer?: ReturnType<typeof setTimeout>;
  private reportedBytes?: number;
  private refreshedAt = Date.now();
  private started = false;
  private full?: { until: number; error: LiveError };

  constructor(ctx: DurableObjectState, env: LiveEnv) {
    super(ctx, env);
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    this.context = ctx.storage.kv.get<Context>("context");
    this.boot();
    for (const ws of ctx.getWebSockets()) {
      const attachment = ws.deserializeAttachment() as Attachment | null;
      if (!attachment) continue;
      const peer = this.track(ws, attachment);
      const waiting = this.waiting.get(peer.doc);
      if (waiting) waiting.push(peer);
      else this.waiting.set(peer.doc, [peer]);
    }
  }

  private boot() {
    this.journal = new DocJournal({
      exec: <T extends Record<string, unknown>>(query: string, ...params: unknown[]) => {
        const cursor = this.ctx.storage.sql.exec(query, ...params);
        const rows = cursor.toArray();
        this.count({ rowsRead: cursor.rowsRead, rowsWritten: cursor.rowsWritten });
        return rows as unknown as T[];
      },
      transaction: run => this.ctx.storage.transactionSync(run),
    });
    this.engine = new DocEngine({
      store: this.journal,
      maxLoadedBytes: MAX_LOADED_BYTES,
      committed: docs => {
        this.events += docs;
        this.settleSoon();
        for (const save of this.saves.splice(0)) save.resolve();
      },
      failed: error => {
        console.error("Live documents could not be saved", this.context?.projectId, this.context?.hub, error);
        // The journal remembers what it wrote. Read it again.
        this.boot();
        for (const save of this.saves.splice(0)) save.reject(new LiveError("unavailable", "The change was not saved.", 503));
      },
    });
  }

  private track(ws: WebSocket, attachment: Attachment) {
    const peer = { ...attachment, send: (text: string) => ws.send(text), close: (code: number, reason: string) => ws.close(code, reason) };
    this.peers.set(ws, peer);
    return peer;
  }

  /** Gives a document back the connections it had before this object slept. */
  private wake(id: string) {
    const waiting = this.waiting.get(id);
    if (!waiting) return;
    this.waiting.delete(id);
    for (const peer of waiting) this.engine.open(peer, true);
  }

  // ---- requests -----------------------------------------------------------

  override async fetch(request: Request): Promise<Response> {
    const action = new URL(request.url).pathname.split("/").pop();
    try {
      if (action === "purge") return Response.json(await this.purge());
      const raw = request.headers.get(INTERNAL_CONTEXT_HEADER);
      if (action === "disconnect") {
        // Every space is asked. The ones never used must not start storing.
        if (!this.context) return Response.json({ ok: true, closedSockets: 0 });
        const { reason, suspend } = await request.json<{ reason: string; suspend: boolean }>();
        if (raw) this.adopt(JSON.parse(raw) as LiveHubRuntimeContext);
        if (suspend) this.remember({ ...this.context, status: "suspended" });
        return Response.json({ ok: true, closedSockets: this.closeAll(1008, reason) });
      }
      if (raw) this.adopt(JSON.parse(raw) as LiveHubRuntimeContext);
      if (this.expiry() < Infinity) await this.arm(Infinity);
      const context = this.access();
      if (action === "ws") return await this.openSocket(request, context);
      const body = await request.json<DocsRequest>();
      const growing = action === "change";
      if (growing) this.checkSpace();
      await this.charge({ kind: "admit", units: { requests: 1, hubRequests: 1 }, growth: growing ? 1 : 0 });
      if (this.access().projectId !== context.projectId) throw suspended();
      const result = await this.serve(action, body);
      this.settleSoon();
      return Response.json(result);
    } catch (error) {
      if (!(error instanceof LiveError)) throw error;
      return Response.json({ error: error.code, message: error.message }, { status: error.status });
    }
  }

  private async serve(action: string | undefined, body: DocsRequest) {
    if (action === "list") {
      const limit = Math.min(Math.max(1, Math.floor(body.limit ?? 100)), 1000);
      const docs = this.journal.list(body.prefix!, body.after, limit)
        // Changes to an open document reach its row later than the journal.
        .map(doc => ({ ...doc, ...this.engine.loaded(doc.id) }));
      return { docs };
    }
    const id = body.id!;
    if (action === "get") {
      const { data, version } = this.engine.read(id);
      return { doc: version ? { id, data, version } : null };
    }
    this.wake(id);
    if (action === "delete") {
      const { version } = this.engine.read(id);
      this.engine.remove(id);
      return { deleted: version > 0 };
    }
    if (action !== "change") throw new LiveError("not_found", "Unknown document operation.");
    let version: number;
    // Registered first: a large change is saved before `change` returns.
    const saved = new Promise<void>((resolve, reject) => this.saves.push({ resolve, reject }));
    this.activeSince ??= Date.now();
    try {
      version = this.engine.change(id, parseDocOps(body.ops));
    } catch (error) {
      this.saves.pop();
      if (error instanceof RangeError) throw new LiveError("payload_too_large", error.message);
      throw new LiveError("invalid", (error as Error).message);
    }
    await saved;
    return { version };
  }

  private async openSocket(request: Request, context: Context): Promise<Response> {
    if (request.headers.get("upgrade")?.toLowerCase() !== "websocket")
      return Response.json({ error: "upgrade_required", message: "Expected WebSocket upgrade." }, { status: 426 });
    const { user, expiresAt, doc, write, clients } = JSON.parse(request.headers.get(INTERNAL_USER_HEADER)!) as {
      user: LiveUser | null; expiresAt: number | null; doc: string; write: boolean; clients: string[];
    };
    if (this.peers.size >= Math.min(MAX_SOCKETS, context.unmetered ? Infinity : context.maxConnections))
      throw new LiveError("limit_exceeded", "Too many connections to this space.", 429);
    const attachment: Attachment = { id: crypto.randomUUID(), doc, user: user?.id ?? "", write, clients, expiresAt };
    const source = this.socketScope(context) + ":" + attachment.id;
    // After a crash the account still counts connections that are gone.
    if (context.account && !context.unmetered) await this.arm(Date.now() + (this.started ? SOCKET_CHECK_MS : 60_000));
    this.started = true;
    await this.charge({ kind: "admit", connect: true, units: { requests: 1, hubRequests: 1 } }, source);
    let client: WebSocket;
    try {
      // The project may have been suspended or deleted while waiting.
      if (this.access().projectId !== context.projectId) throw suspended();
      const pair = new WebSocketPair();
      client = pair[0];
      this.ctx.acceptWebSocket(pair[1]);
      pair[1].serializeAttachment(attachment);
      const peer = this.track(pair[1], attachment);
      this.wake(doc);
      this.engine.open(peer);
    } catch (error) {
      await this.charge({ kind: "report", units: {}, snapshot: { sockets: 0 } }, source);
      throw error;
    }
    const protocol = request.headers.get(INTERNAL_SUBPROTOCOL_HEADER);
    return new Response(null, { status: 101, webSocket: client, headers: protocol ? { "sec-websocket-protocol": protocol } : {} });
  }

  // ---- connections --------------------------------------------------------

  override webSocketMessage(ws: WebSocket, message: string | ArrayBuffer) {
    const peer = this.peers.get(ws);
    if (!peer || ws.readyState !== WebSocket.OPEN) return;
    if (typeof message !== "string" || message.length > DOC_MAX_MESSAGE_BYTES) return ws.close(DOC_CLOSE.invalid, "Unexpected message.");
    const now = Date.now();
    const bucket = this.buckets.get(ws) ?? { tokens: BURST, at: now };
    bucket.tokens = Math.min(BURST, bucket.tokens + (now - bucket.at) * RATE / 1000) - 1 - Math.floor(message.length / 32_768);
    bucket.at = now;
    this.buckets.set(ws, bucket);
    // The client keeps what it sent and tries again later.
    if (bucket.tokens < 0) return ws.close(DOC_CLOSE.busy, "Too many changes at once.");
    this.count({ messages: 1 });
    try {
      this.access();
      this.checkSpace();
    } catch (error) {
      return ws.close(DOC_CLOSE.busy, (error as Error).message);
    }
    this.activeSince ??= now;
    this.wake(peer.doc);
    this.engine.receive(peer, message);
    this.settleSoon();
    if (now - this.refreshedAt > REFRESH_MS) {
      this.refreshedAt = now;
      this.ctx.waitUntil(this.refresh());
    }
  }

  override async webSocketClose(ws: WebSocket, code = 1006, reason = "") {
    if (code !== 1006 && ws.readyState !== WebSocket.CLOSED) {
      try {
        if (code === 1005) ws.close();
        else ws.close(code, reason);
      } catch { /* The peer may already have gone away. */ }
    }
    const peer = this.peers.get(ws);
    if (!peer) return;
    this.peers.delete(ws);
    this.wake(peer.doc);
    this.engine.close(peer);
    this.settleSoon();
    if (!this.context) return;
    try {
      await this.charge({ kind: "report", units: {}, snapshot: { sockets: 0 } }, this.socketScope(this.context) + ":" + peer.id);
    } catch {
      await this.arm(Date.now() + 60_000);
    }
  }

  override webSocketError(ws: WebSocket) { return this.webSocketClose(ws); }

  /** Saves what it can, then closes everything. */
  private closeAll(code: number, reason: string) {
    this.engine.commit();
    this.waiting.clear();
    this.engine.reset(code, reason);
    let closed = 0;
    for (const ws of this.ctx.getWebSockets()) {
      try { ws.close(code, reason); closed++; } catch { /* Already closed. */ }
    }
    return closed;
  }

  // ---- project ------------------------------------------------------------

  private adopt(from: LiveHubRuntimeContext) {
    const { projectId, projectSlug, hub, configVersion, isAnonymous, protectedApp, expiresAt, unmetered, account, limits } = from;
    // Another isolate can still hold an older configuration and may have
    // checked the caller against credentials that no longer apply.
    const known = this.context?.projectId === projectId ? this.context : undefined;
    if (known && ((configVersion ?? 0) < (known.configVersion ?? 0) || (known.isAnonymous === false && isAnonymous) ||
        (known.status === "suspended" && configVersion && configVersion === known.configVersion)))
      throw new LiveError("forbidden", "Project access changed. Retry shortly.");
    this.remember({
      projectId, projectSlug, hub, configVersion, isAnonymous, protectedApp, expiresAt, unmetered, account, status: from.status ?? "active",
      monthlyEvents: limits.monthlyEvents, maxStorageBytes: limits.maxStorageBytes ?? DOC_MAX_BYTES, maxConnections: limits.maxConnectionsPerProject,
    });
  }

  private remember(context: Context) {
    if (JSON.stringify(context) !== JSON.stringify(this.context)) this.ctx.storage.kv.put("context", context);
    this.context = context;
  }

  private access(): Context {
    if (!this.context || this.context.status !== "active") throw suspended();
    if (this.expiry() <= Date.now()) throw new LiveError("project_expired", "Preview expired.");
    return this.context;
  }

  private expiry() {
    return documentExpiry(this.context);
  }

  private async lookup() {
    const { DURANGO_CONTROL_PLANE_URL, DURANGO_LIVE_STATIC_PROJECTS_JSON } = this.env;
    if (!this.context || (!DURANGO_CONTROL_PLANE_URL && !DURANGO_LIVE_STATIC_PROJECTS_JSON)) return undefined;
    return getProjectConfig(this.context.projectSlug, this.env, { bypassCache: true });
  }

  private async refresh() {
    const { projectId, hub } = this.context!;
    try {
      const project = await this.lookup();
      if (project === undefined || this.context?.projectId !== projectId) return;
      if (project?.id === projectId) this.adopt(buildRuntimeContext(project, hub));
      else this.remember({ ...this.context, status: "suspended" });
    } catch { return; /* Keep serving through an outage. */ }
    if (this.context.status !== "active") this.closeAll(1008, "Project suspended");
  }

  private async purge() {
    clearTimeout(this.settleTimer);
    this.settleTimer = undefined;
    this.waiting.clear();
    this.engine.reset(1001, "Project purged or expired");
    let closedSockets = 0;
    for (const ws of this.ctx.getWebSockets()) {
      try { ws.close(1001, "Project purged or expired"); closedSockets++; } catch { /* Already closed. */ }
    }
    this.peers.clear();
    this.context = undefined;
    for (const save of this.saves.splice(0)) save.reject(suspended());
    await this.ctx.storage.deleteAlarm();
    await this.ctx.storage.deleteAll();
    this.usage = {};
    this.boot();
    return { purged: true, closedSockets };
  }

  private async arm(at: number) {
    const alarm = await this.ctx.storage.getAlarm();
    if (!alarm || alarm > at) await this.ctx.storage.setAlarm(Math.min(at, this.expiry() + 60_000));
  }

  override async alarm() {
    const context = this.context;
    if (!context) return;
    if (this.expiry() <= Date.now()) {
      try {
        // The preview may have been claimed since this object last heard.
        const project = await this.lookup();
        if (project === undefined) return this.ctx.storage.setAlarm(Date.now() + 15 * 60_000);
        if (project?.id === context.projectId && documentExpiry(project) > Date.now())
          this.adopt(buildRuntimeContext(project, context.hub));
        else return void await this.purge();
      } catch {
        return this.ctx.storage.setAlarm(Date.now() + 15 * 60_000);
      }
    }
    // Clears connections whose close was never reported.
    let next = this.peers.size && context.account && !context.unmetered ? SOCKET_CHECK_MS : 0;
    try {
      const active = [...this.peers].filter(([ws]) => ws.readyState === WebSocket.OPEN).map(([, peer]) => peer.id);
      const result = await this.charge({ kind: "sockets", active, before: Date.now() - 10_000 }, this.socketScope(context));
      if (result?.socketsPending) next = 60_000;
    } catch { next = 60_000; }
    if (next) await this.arm(Date.now() + next);
    else if (this.expiry() < Infinity) await this.arm(this.expiry() + 60_000);
  }

  // ---- usage --------------------------------------------------------------

  private socketScope(context: Context) { return context.projectId + ":ws:" + encodeURIComponent(context.hub); }

  private async charge(op: Parameters<typeof meter>[2], source?: string) {
    const context = this.context;
    if (!context?.account || context.unmetered) return;
    return meter(this.env, context.account, op, source ?? context.projectId + ":" + context.hub);
  }

  private count(units: Counters) {
    for (const key of Object.keys(units) as (keyof Counters)[]) {
      if (units[key]) this.usage[key] = (this.usage[key] ?? 0) + units[key]!;
    }
  }

  private checkSpace() {
    if (this.full && this.full.until > Date.now()) throw this.full.error;
  }

  /** Reports at most every ten seconds, and right away once nobody is here. */
  private settleSoon() {
    if (this.engine.busy && this.settleTimer) return;
    const now = Date.now();
    if (!this.engine.busy && this.activeSince !== undefined) {
      this.count({ activeMs: now - this.activeSince });
      this.activeSince = undefined;
    }
    const wait = !this.engine.busy && !this.peers.size ? 0 : Math.max(0, this.settledAt + SETTLE_MS - now);
    if (!wait && !this.engine.busy) {
      clearTimeout(this.settleTimer);
      this.settleTimer = undefined;
      this.ctx.waitUntil(this.settle());
    } else this.settleTimer ??= setTimeout(() => {
      this.settleTimer = undefined;
      this.ctx.waitUntil(this.settle());
    }, wait || SETTLE_MS);
  }

  private async settle() {
    const context = this.context, now = Date.now();
    this.settledAt = now;
    if (this.activeSince !== undefined) {
      this.count({ activeMs: now - this.activeSince });
      this.activeSince = now;
    }
    const units = this.usage, events = this.events;
    this.usage = {};
    this.events = 0;
    if (!context || context.unmetered || (!Object.keys(units).length && !events)) return;
    const bytes = this.ctx.storage.sql.databaseSize;
    try {
      if (!context.account || context.account.mode === "shadow") this.countMonth(context, events, bytes);
      // Never sent twice: after a lost reply it may already be billed.
      await this.charge({ kind: "admit", units });
      if (this.reportedBytes === undefined || Math.abs(bytes - this.reportedBytes) >= 65_536) {
        await this.charge({ kind: "report", units: {}, snapshot: { database: bytes } });
        this.reportedBytes = bytes;
        if (units.rowsWritten) await this.charge({ kind: "admit", growth: 1 });
      }
      this.full = undefined;
    } catch (error) {
      if (!(error instanceof LiveError) || error.code === "unavailable") return console.error("Usage settlement failed", context.projectId, context.hub);
      if (this.context?.projectId !== context.projectId) return;
      this.full = { until: Date.now() + 60_000, error };
      if (error.code !== "storage_quota_exceeded") this.closeAll(DOC_CLOSE.busy, "Usage limit reached");
    }
  }

  /** Limits of projects that are not on usage billing. */
  private countMonth({ monthlyEvents, maxStorageBytes }: Context, events: number, bytes: number) {
    const month = new Date().toISOString().slice(0, 7);
    const saved = this.ctx.storage.kv.get<{ month: string; events: number }>("events");
    const total = (saved?.month === month ? saved.events : 0) + events;
    if (events) this.ctx.storage.kv.put("events", { month, events: total });
    if (total > monthlyEvents) throw new LiveError("limit_exceeded", "Monthly event limit reached.", 429);
    if (bytes > maxStorageBytes) throw new LiveError("storage_quota_exceeded", "Project storage limit reached.", 429);
  }
}

const suspended = () => new LiveError("project_suspended", "Inactive project.", codeToStatus("project_suspended"));
