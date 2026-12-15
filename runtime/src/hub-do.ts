import { payerName, updateBudget, type Reservation } from "./payer-budget";
import { enqueueShard } from "./workflow-shard";
import { provider } from "./capabilities";
import { functionsDisabled, previewsDisabled } from "./hosted-budgets";
import { DurableObject } from "cloudflare:workers";
import { buildRuntimeContext, getProjectConfig } from "./config-store";
import {
  estimateSqlRowBytes,
  MAX_DB_QUERY_RESULT_BYTES,
  StandaloneLiveHubCore,
  type LiveSocketHandle,
  type StandaloneSocketAttachment,
} from "./hub-core";
import {
  INTERNAL_SUBPROTOCOL_HEADER,
  INTERNAL_USER_HEADER,
  LiveError,
  type LiveEnv,
  type LiveUser,
} from "./types";

function wrapWebSocket(ws: WebSocket): LiveSocketHandle {
  return {
    send: (data) => ws.send(data),
    close: (code, reason) => ws.close(code, reason),
    getAttachment: () => {
      try {
        return (ws.deserializeAttachment() as StandaloneSocketAttachment | null) ?? null;
      } catch {
        return null;
      }
    },
    setAttachment: (attachment) => {
      ws.serializeAttachment(attachment);
    },
  };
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

export class DurangoLiveHub extends DurableObject<LiveEnv> {
  private readonly core: StandaloneLiveHubCore;

  constructor(ctx: DurableObjectState, env: LiveEnv) {
    super(ctx, env);
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    this.core = new StandaloneLiveHubCore({
      sql: {
        exec: <T extends Record<string, unknown>>(query: string, ...params: unknown[]) =>
          this.ctx.storage.sql.exec(query, ...params).toArray() as unknown as T[],
        execBounded: <T extends Record<string, unknown>>(maxRows: number, query: string, ...params: unknown[]) => {
          const cursor = this.ctx.storage.sql.exec(query, ...params);
          const rows: T[] = [];
          let totalBytes = 0;
          let truncated = false;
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
          return { rows, truncated };
        },
        transactionSync: <T>(fn: () => T): T => this.ctx.storage.transactionSync(fn),
      },
      sockets: {
        list: () => this.ctx.getWebSockets().map(wrapWebSocket),
      },
      alarm: {
        set: (ts) => this.ctx.storage.setAlarm(ts),
        delete: () => this.ctx.storage.deleteAlarm(),
      },
      getDatabaseSize: () => this.ctx.storage.sql.databaseSize,
      deleteAll: async () => {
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
      // A later alarm (including preview expiry) can predate a committed,
      // earlier intent whose registration was interrupted.
      if (this.core.getRuntimeContext().status === "active") {
        await this.core.syncAlarm(await this.ctx.storage.getAlarm());
      }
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

  override async fetch(request: Request): Promise<Response> {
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

      this.ctx.acceptWebSocket(server);
      server.serializeAttachment(attachment);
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
    await this.core.onMessage(wrapWebSocket(ws), message);
  }

  override async webSocketClose(ws: WebSocket): Promise<void> {
    this.core.onDisconnect(wrapWebSocket(ws));
  }

  override async webSocketError(ws: WebSocket): Promise<void> {
    this.core.onDisconnect(wrapWebSocket(ws));
  }

  override async alarm(): Promise<void> {
    await this.core.runAlarm();
  }
}
