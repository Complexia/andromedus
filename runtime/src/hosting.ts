import { meter } from "./account-usage";
import { UsageBatch } from "./usage-batch";
import { previewShell, previewPolicy, reportLink, screenUpload, checkPreviewFiles } from "./preview-policy";
import { sha256Hex, sha256HexBytes } from "./auth";
import { buildRuntimeContext, DEFAULT_CONFIG_CACHE_TTL_MS, getProjectConfig } from "./config-store";
import type { ReleaseFence } from "./hosted-functions";
import { projectHubObjectName } from "./sharding";
import { INTERNAL_CONTEXT_HEADER, INTERNAL_SECRET_AUTHED_HEADER, LiveError, type LiveEnv, type LiveProjectConfig } from "./types";
import { dailyHostedLimits, previewsDisabled, reserveRead, type DailyUsage } from "./hosted-budgets";

// Hosting never accepts bucket keys, project IDs or hostnames from a manifest.
// Each project owns one stable origin and one release writer. Only immutable,
// verified blobs are shared between its active, rollback and pending releases.
const MIB = 1024 * 1024;
const MAX_FILE_BYTES = 24 * MIB;
const MAX_TOTAL_BYTES = 128 * MIB;
const MAX_FILES = 512;
const UPLOAD_TTL = 15 * 60_000;
const CLAIM_GRACE_MS = 60_000;
const CONFIG_RETRY_MS = 5 * 60_000;
const HASH = /^[0-9a-f]{64}$/;
const UPLOAD = /^\/hosting\/upload\/([a-f0-9-]{36})\/([a-f0-9]{64})$/;
const SITE = /^amd-[a-f0-9]{32}$/;
const DOMAIN = ".durango.run";
const BLOCKED = /(?:^|\/)(?:package(?:-lock)?\.json|bun\.lockb?|pnpm-lock\.yaml|node_modules|__andromedus)(?:\/|$)|\.(?:map|pem|key|p12|sqlite3?|db|env|local)$/i;

type FileEntry = { path: string; sha256: string; size: number };
// Only a fresh deployment made by the claimed owner can leave the shell.
type Release = { backendRelease?: string; backendVersion?: string; id: string; spa: boolean; files: FileEntry[]; ownerPublished?: true };
type Owner = Pick<LiveProjectConfig, "id" | "slug" | "expiresAt" | "isAnonymous" | "protectedApp" | "hostedLabel" | "account"> & { tier?: LiveProjectConfig["tier"] };
export type HostingChargeOwner = Pick<Owner, "id" | "isAnonymous" | "tier" | "account">;
export type HostingChargeResult = { status: 204 | 429 | 503 };
const READ_USAGE_FLUSH_THRESHOLD = 64;
const READ_USAGE_FLUSH_DELAY_MS = 5_000;
const READ_USAGE_ALARM_DELAY_MS = 30_000;
type Commit = { release: string; version: string };
type State = {
  transition?: ReleaseFence;
  owner: Owner;
  active?: Release;
  previous?: Release;
  pending?: Release & { until: number; preview: boolean };
  pausedAt?: number;
  reservedUntil?: number;
};

export async function siteLabel(id: string): Promise<string> {
  return "amd-" + (await sha256Hex("andromedus:hosting:v1:" + id)).slice(0, 32);
}

function origin(site: string): string {
  return "https://" + site + DOMAIN;
}

export async function isHostedOrigin(id: string, value: string | null, hostedLabel?: string | null): Promise<boolean> {
  if (hostedLabel && value === origin(hostedLabel)) return true;
  if (!value || !/^https:\/\/amdp?-/.test(value)) return false;
  const site = await siteLabel(id);
  return value === origin(site) || value === origin(site.replace(/^amd-/, "amdp-"));
}

function validPath(path: string) {
  return typeof path === "string" && path.length <= 240 && !/[\u0000-\u001f\u007f\\?#]/.test(path)
    && path.split("/").every((p) => !!p && !p.startsWith("."))
    && !BLOCKED.test(path);
}

function release(body: Record<string, unknown>): Release {
  if (!Array.isArray(body.files) || !body.files.length || body.files.length > MAX_FILES) {
    throw new LiveError("invalid", "Expected 1–512 static files.");
  }
  if (body.spa !== undefined && typeof body.spa !== "boolean") {
    throw new LiveError("invalid", "spa must be a boolean.");
  }
  const paths = new Set<string>();
  const sizes = new Map<string, number>();
  let total = 0;
  const files = body.files.map((entry) => {
    const { path, sha256, size } = entry ?? {};
    if (!validPath(path) || paths.has(path) || typeof sha256 !== "string" || !HASH.test(sha256)
        || !Number.isSafeInteger(size) || size < 0 || (sizes.has(sha256) && sizes.get(sha256) !== size)) {
      throw new LiveError("invalid", "Invalid or duplicate static file entry.");
    }
    total += size;
    if (size > MAX_FILE_BYTES || total > MAX_TOTAL_BYTES) {
      throw new LiveError("payload_too_large", "Static release exceeds 24 MiB/file or 128 MiB total.");
    }
    paths.add(path);
    sizes.set(sha256, size);
    return { path, sha256, size };
  });
  if (!files.some(f => f.path === "index.html" && f.size)) {
    throw new LiveError("invalid", "A non-empty index.html is required.");
  }
  return { id: crypto.randomUUID(), files, spa: body.spa !== false };
}

function prefix(site: string) {
  return "hosting/v1/" + site + "/";
}

async function readState(bucket: R2Bucket, site: string): Promise<State | null> {
  const obj = await bucket.get(prefix(site) + "state.json");
  return obj ? obj.json<State>() : null;
}

function expired(owner: Owner): boolean {
  if (owner.isAnonymous && !owner.expiresAt) return true;
  return !!owner.expiresAt && !(Date.parse(owner.expiresAt) > Date.now());
}

function result(site: string, owner: Owner, state: State | null, extra = {}) {
  return Response.json({
    url: origin(owner.hostedLabel || site),
    release: state?.active?.id ?? null,
    previous: state?.previous?.id ?? null,
    pairedReleases: !owner.isAnonymous,
    backendRelease: state?.active?.backendRelease,
    previousBackendRelease: state?.previous?.backendRelease,
    backendVersion: state?.active?.backendVersion,
    previousBackendVersion: state?.previous?.backendVersion,
    expiresAt: owner.expiresAt ?? null,
    ...extra,
  }, { headers: { "cache-control": "no-store" } });
}

function writer(env: LiveEnv, site: string) {
  const ns = env.LIVE_HOSTING;
  if (!ns || !env.STORAGE_BUCKET) throw new LiveError("unavailable", "Hosting is not configured.");
  return ns.get(ns.idFromName(site));
}

// Only the authenticated Worker constructs these internal headers. In particular,
// the public read service never forwards an arbitrary request to the writer.
export async function hostingRequest(env: LiveEnv, project: LiveProjectConfig, path: string, request: Request, grantId?: string) {
  const { id, slug, expiresAt, isAnonymous, protectedApp, tier, hostedLabel } = project;
  const site = await siteLabel(id);
  const stub = writer(env, site);
  if (request.method === "GET" && path === "/hosting/status") {
    const state = await readState(env.STORAGE_BUCKET!, site);
    if (!state?.transition) return result(site, project, state);
  } else if (!(request.method === "PUT" && UPLOAD.test(path))
    && !(request.method === "POST" && /^\/hosting\/(reserve|prepare|activate|revert|publish|rollback|delete)$/.test(path))) {
    throw new LiveError("not_found", "Unknown hosting endpoint.");
  }
  return stub.fetch(new Request("https://writer.internal" + path, {
    method: request.method,
    body: request.body,
    headers: {
      "x-owner": JSON.stringify({ id, slug, expiresAt, isAnonymous, protectedApp, tier, hostedLabel, account: project.account }),
      ...(grantId && { "x-grant": grantId }),
      "x-preview": request.headers.has("x-andromedus-preview") ? "1" : "0",
    },
  }));
}

export async function refreshHostedShadow(env: LiveEnv, project: LiveProjectConfig) {
  const { id, account } = project;
  return writer(env, await siteLabel(id)).fetch(new Request("https://writer.internal/refresh-shadow", {
    method: "POST", headers: { "x-owner": JSON.stringify({ id, account }) },
  }));
}

export async function revokeHosting(env: LiveEnv, id: string, op: "purge" | "suspend" | "claim") {
  if (!env.LIVE_HOSTING) return;
  const response = await writer(env, await siteLabel(id)).fetch(new Request("https://writer.internal/" + op, {
    method: "POST", headers: { "x-owner": JSON.stringify({ id }) },
  }));
  if (!response.ok) throw new LiveError("unavailable", "Unable to revoke hosted application.");
}

async function bounded(request: Request, limit: number, reserve?: (size: number) => boolean): Promise<Uint8Array> {
  const reader = request.body?.getReader();
  if (!reader) return new Uint8Array();
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > limit) {
      await reader.cancel().catch(() => {});
      throw new LiveError("payload_too_large", "Hosting request too large.");
    }
    if (reserve && !reserve(value.byteLength)) {
      await reader.cancel().catch(() => {});
      throw new LiveError("limit_exceeded", "Upload busy. Retry in sequence.");
    }
    chunks.push(value);
  }
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
}

// The anonymous shell and guest origins spend a shared budget in the same
// durable writer. There are no per-region copies of the meter.
async function chargeRead(env: LiveEnv, project: LiveProjectConfig, bytes: number, site: string): Promise<Response | null> {
  const unavailable = () => new Response(null, { status: 503, headers: { "cache-control": "no-store" } });
  if (previewsDisabled(env, project)) return unavailable();
  const owner: HostingChargeOwner = {
    id: project.id,
    isAnonymous: project.isAnonymous,
    tier: project.tier,
    account: project.account,
  };
  const stub = writer(env, site) as DurableObjectStub & {
    chargeReadRpc?: (owner: HostingChargeOwner, bytes: number) => Promise<HostingChargeResult>;
  };
  let status: number;
  if (typeof stub.chargeReadRpc === "function") {
    const res = await stub.chargeReadRpc(owner, bytes);
    status = res.status;
  } else {
    const response = await stub.fetch(new Request("https://writer.internal/charge", {
      method: "POST",
      headers: {
        "x-owner": JSON.stringify(owner),
        "x-bytes": String(bytes),
      },
    }));
    status = response.status;
  }
  if (status === 204) return null;
  if (status === 429) {
    const retry = 86_400 - Math.floor(Date.now() / 1_000) % 86_400;
    return new Response(null, { status: 429, headers: { "cache-control": "no-store", "retry-after": String(retry) } });
  }
  return unavailable();
}

// A single writer per origin serializes checks, release changes and garbage
// collection. Only state.json switches the live release.
export class LiveHosting {
  private readonly bucket: R2Bucket;
  private readonly readBatch: UsageBatch;
  private readUsageLock: Promise<void> = Promise.resolve();
  private readUsage: DailyUsage | undefined;
  private readUsageLoaded = false;
  private dirtyReads = 0;
  private readUsageFlushScheduled = false;

  constructor(private readonly ctx: DurableObjectState, private readonly env: LiveEnv) {
    this.bucket = env.STORAGE_BUCKET!;
    this.readBatch = new UsageBatch(
      async (account, source, op) => (await meter(this.env, account, op, source)) ?? {},
      async (account, source, report) => {
        if (
          !report.window &&
          !Object.keys(report.units).length &&
          !report.snapshot &&
          !report.settled?.length &&
          !report.releases?.length
        ) {
          return;
        }
        await meter(this.env, account, { ...report, direct: !!report.window }, source);
      },
      (flush, delay) => {
        const task = new Promise<void>((resolve) => {
          const timer = setTimeout(resolve, delay);
          if (typeof this.ctx.waitUntil !== "function" && typeof timer === "object" && timer && "unref" in timer) {
            (timer as { unref?: () => void }).unref?.();
          }
        })
          .then(flush)
          .catch(() => {});
        if (typeof this.ctx.waitUntil === "function") {
          this.ctx.waitUntil(task);
        }
      },
    );
  }

  /** Resets the in-memory read usage cache (used when storage is modified externally in tests). */
  resetReadUsageCache(): void {
    this.readUsage = undefined;
    this.readUsageLoaded = false;
    this.dirtyReads = 0;
    this.readUsageFlushScheduled = false;
  }

  private async loadReadUsage(): Promise<DailyUsage | undefined> {
    if (!this.readUsageLoaded) {
      this.readUsage = await this.ctx.storage.get<DailyUsage>("readUsage");
      this.readUsageLoaded = true;
    }
    return this.readUsage;
  }

  private async setBusinessAlarm(at: number): Promise<void> {
    await this.ctx.storage.put("businessAlarmAt", at);
    const current = typeof this.ctx.storage.getAlarm === "function"
      ? await this.ctx.storage.getAlarm()
      : null;
    if (current === null || at < current || !this.dirtyReads) {
      await this.ctx.storage.setAlarm(at);
    }
  }

  private async armReadFlushAlarm(): Promise<void> {
    const due = Date.now() + READ_USAGE_ALARM_DELAY_MS;
    const current = typeof this.ctx.storage.getAlarm === "function"
      ? await this.ctx.storage.getAlarm()
      : null;
    if (current === null || due < current) {
      await this.ctx.storage.put("readFlushAlarm", true);
      await this.ctx.storage.setAlarm(due);
    }
  }

  private scheduleReadUsageFlush(): void {
    if (this.readUsageFlushScheduled) return;
    this.readUsageFlushScheduled = true;
    const alarmTask = this.armReadFlushAlarm().catch(() => {});
    const timerTask = new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, READ_USAGE_FLUSH_DELAY_MS);
      if (typeof this.ctx.waitUntil !== "function" && typeof timer === "object" && timer && "unref" in timer) {
        (timer as { unref?: () => void }).unref?.();
      }
    })
      .then(() => this.persistDirtyReadUsage(true))
      .catch(() => {});
    if (typeof this.ctx.waitUntil === "function") {
      this.ctx.waitUntil(Promise.all([alarmTask, timerTask]));
    }
  }

  private async persistDirtyReadUsage(manageAlarm = true): Promise<void> {
    const prev = this.readUsageLock;
    let release!: () => void;
    this.readUsageLock = new Promise<void>((resolve) => { release = resolve; });
    await prev;
    try {
      this.readUsageFlushScheduled = false;
      if (this.dirtyReads > 0 && this.readUsage) {
        await this.ctx.storage.put("readUsage", this.readUsage);
        this.dirtyReads = 0;
      }
      if (manageAlarm && (await this.ctx.storage.get<boolean>("readFlushAlarm"))) {
        await this.ctx.storage.delete("readFlushAlarm");
        const businessAlarmAt = await this.ctx.storage.get<number>("businessAlarmAt");
        if (businessAlarmAt !== undefined) {
          await this.ctx.storage.setAlarm(businessAlarmAt);
        } else {
          await this.ctx.storage.deleteAlarm();
        }
      }
    } finally {
      release();
    }
  }

  /** Flushes any buffered daily read counters and open batched static-read usage window. */
  async flushReadUsage(): Promise<void> {
    await this.persistDirtyReadUsage(true);
    await this.readBatch.flushOpen();
  }

  private async commitReadUsage(owner: Owner, bytes: number): Promise<void> {
    const prev = this.readUsageLock;
    let release!: () => void;
    this.readUsageLock = new Promise<void>((resolve) => { release = resolve; });
    await prev;
    try {
      const previous = await this.loadReadUsage();
      const next = reserveRead(previous, owner, bytes, Date.now());
      this.readUsage = next;
      this.dirtyReads += 1;
      const cap = dailyHostedLimits(owner);
      const nearCountLimit = cap.requests - next.count <= READ_USAGE_FLUSH_THRESHOLD;
      const nearByteLimit = cap.bytes - next.bytes <= Math.max(bytes * READ_USAGE_FLUSH_THRESHOLD, 4 * MIB);
      if (
        next.count === 1 ||
        this.dirtyReads >= READ_USAGE_FLUSH_THRESHOLD ||
        nearCountLimit ||
        nearByteLimit
      ) {
        await this.ctx.storage.put("readUsage", next);
        this.dirtyReads = 0;
        this.readUsageFlushScheduled = false;
        if (await this.ctx.storage.get<boolean>("readFlushAlarm")) {
          await this.ctx.storage.delete("readFlushAlarm");
          const businessAlarmAt = await this.ctx.storage.get<number>("businessAlarmAt");
          if (businessAlarmAt !== undefined) {
            await this.ctx.storage.setAlarm(businessAlarmAt);
          } else {
            await this.ctx.storage.deleteAlarm();
          }
        }
      } else {
        this.scheduleReadUsageFlush();
      }
    } finally {
      release();
    }
  }

  private async chargeReadCore(owner: Owner, bytes: number): Promise<void> {
    // Static asset metering runs OUTSIDE blockConcurrencyWhile so concurrent
    // GET/HEAD requests never serialize on a remote account usage RPC.
    const now = Date.now();
    const previewUsage = await this.loadReadUsage();
    reserveRead(previewUsage, owner, bytes, now);
    if (owner.account) {
      const batch = await this.readBatch.begin(
        owner.account,
        owner.id + ":site",
        { requests: 1, hubRequests: 1, fileReads: 2 },
        0,
      );
      await this.readBatch.finish(batch, { kind: "report", units: {} });
    }
    await this.commitReadUsage(owner, bytes);
  }

  /** Native DO RPC entrypoint for charging a static-asset read without HTTP framing overhead. */
  async chargeReadRpc(owner: HostingChargeOwner, bytes: number): Promise<HostingChargeResult> {
    try {
      await this.chargeReadCore(owner as Owner, bytes);
      return { status: 204 };
    } catch (err) {
      return { status: err instanceof LiveError && err.status === 429 ? 429 : 503 };
    }
  }

  private bufferedUploads = 0;

  async fetch(request: Request): Promise<Response> {
    let reserved = 0;
    try {
      const path = new URL(request.url).pathname;
      const owner = JSON.parse(request.headers.get("x-owner")!) as Owner;
      if (path === "/charge" && request.method === "POST") {
        const bytes = Number(request.headers.get("x-bytes") ?? NaN);
        await this.chargeReadCore(owner, bytes);
        return new Response(null, { status: 204 });
      }
      const site = await siteLabel(owner.id);
      const preview = request.headers.get("x-preview") === "1";
      const upload = UPLOAD.exec(path);
      // Never hold a lock while waiting for a client to stream their payload.
      // Hashing, screening and storing need transient copies. Share a single
      // byte budget across concurrent uploads to this project's writer.
      const bytes = upload
        ? await bounded(request, MAX_FILE_BYTES, size => {
            if (this.bufferedUploads + size > MAX_FILE_BYTES) return false;
            this.bufferedUploads += size;
            reserved += size;
            return true;
          })
        : await bounded(request, path === "/hosting/activate" ? 2 * MIB : 512 * 1024);
      let body: Record<string, unknown> = {};
      if (upload) {
        if (await sha256HexBytes(bytes) !== upload[2]) throw new LiveError("invalid", "Upload digest mismatch.");
      } else if (bytes.length) {
        try { body = JSON.parse(new TextDecoder().decode(bytes)); }
        catch { throw new LiveError("invalid", "Invalid hosting request."); }
        if (!body || typeof body !== "object" || Array.isArray(body)) throw new LiveError("invalid", "Expected an object.");
      }
      return await this.ctx.blockConcurrencyWhile(async () => {
        try {
          return await this.write(site, owner, path, upload, bytes, body, preview, request.headers.get("x-grant"));
        } catch (err) {
          // A rejected blockConcurrencyWhile resets the object and aborts other uploads.
          return this.error(err);
        }
      });
    } catch (err) {
      return this.error(err);
    } finally {
      this.bufferedUploads -= reserved;
    }
  }

  private error(err: unknown) {
    const e = err instanceof LiveError ? err : new LiveError("unavailable", "Hosting temporarily unavailable.");
    return Response.json({ error: e.code, message: e.message }, { status: e.status });
  }

  // The upload origin can move between edge locations. Record its budget in
  // the single project writer rather than relying on each location's limiter.
  private async charge(bytes: number, owner: Owner) {
    const now = Date.now();
    let used = await this.ctx.storage.get<{ start: number; operations: number; bytes: number }>("usage");
    if (!used || now - used.start >= 86_400_000) used = { start: now, operations: 0, bytes: 0 };
    const factor = owner.isAnonymous ? 1 : owner.tier === "scale" ? 256 : owner.tier === "pro" ? 32 : owner.tier === "payg" ? 16 : 4;
    if (used.operations >= factor * 12_000 || used.bytes + bytes > factor * 256 * MIB) {
      throw new LiveError("limit_exceeded", "Hosting upload budget exhausted. Retry tomorrow.");
    }
    await this.ctx.storage.put("usage", { start: used.start, operations: used.operations + 1, bytes: used.bytes + bytes });
  }

  private async write(
    site: string, owner: Owner, path: string, upload: RegExpExecArray | null, bytes: Uint8Array,
    body: Record<string, unknown>, preview: boolean, grantId: string | null,
  ): Promise<Response> {
    if (path === "/purge") {
      // Purging permanently fences an in-flight upload or a cached project key.
      await this.ctx.storage.put("purged", true);
      await this.ctx.storage.delete("clearOwner");
      await this.ctx.storage.put("site", site);
      await this.setBusinessAlarm(Date.now() + 60_000);
      await this.clear(site);
      return result(site, owner, null);
    }
    if (await this.ctx.storage.get("purged")) throw new LiveError("not_found", "Project deleted.");
    if (path === "/refresh-shadow") {
      if (owner.account?.mode !== "shadow") throw new LiveError("forbidden", "Shadow metering required.");
      // Serialize with uploads and collection. Count each retained blob once,
      // including uploads in progress, without changing or collecting releases.
      const root = prefix(site) + "blobs/";
      const sizes: Record<string, number> = {};
      let cursor: string | undefined;
      do {
        const page: R2Objects = await this.bucket.list({ prefix: root, cursor, limit: 1000 });
        for (const obj of page.objects) sizes[obj.key.slice(root.length)] = obj.size;
        cursor = page.truncated ? page.cursor : undefined;
      } while (cursor);
      const files = Object.values(sizes).reduce((sum, size) => sum + size, 0);
      await this.ctx.storage.put("meterFiles", sizes);
      const result = await meter(this.env, owner.account, { kind: "report", units: {}, snapshot: { files } }, owner.id + ":site");
      return result ? Response.json({ files }) : new Response(null, { status: 503 });
    }
    // A request can finish reading its body after the account transaction.
    // Fence all pre-claim writers here, including deletes and delayed uploads.
    if (path === "/claim") {
      await this.ctx.storage.put("claimed", true);
      const state = await readState(this.bucket, site);
      if (state?.pending && state.owner.isAnonymous) {
        await this.save(site, { ...state, pending: undefined });
        await this.collect(site, { ...state, pending: undefined });
      }
      return result(site, owner, state);
    }
    if (owner.isAnonymous && await this.ctx.storage.get("claimed")) {
      throw new LiveError("conflict", "Preview already claimed.");
    }
    if (path !== "/hosting/delete" && path !== "/suspend") {
      // A previously authorized write can finish streaming after moderation.
      // Fence it even if there was no site yet, or a delete cleared state.json.
      const pausedUntil = await this.ctx.storage.get<number>("pausedUntil");
      if (pausedUntil && pausedUntil > Date.now()) throw new LiveError("not_found", "Project suspended.");
      await this.charge(bytes.length, owner);
      await meter(this.env, owner.account, {
        kind: "admit", growth: upload ? bytes.length : 0,
        units: { requests: 1, hubRequests: 1, fileWrites: 1, fileReads: 1 },
      }, owner.id + ":site");
    }
    let state = await readState(this.bucket, site);
    if (state && state.owner.id !== owner.id) throw new LiveError("conflict", "Hosting identity changed.");
    if (path === "/suspend") {
      const pausedAt = Date.now();
      await this.ctx.storage.put("pausedUntil", pausedAt + DEFAULT_CONFIG_CACHE_TTL_MS);
      if (state) {
        const suspended: State = { ...state, pausedAt, pending: state.transition ? state.pending : undefined };
        await this.save(site, suspended);
        if (state.pending && !state.transition) await this.collect(site, suspended);
      }
      return result(site, owner, state);
    }
    if (expired(owner)) throw new LiveError("project_expired", "Project expired.");
    if (state?.transition) state = await this.recover(site, state);
    if (path === "/hosting/status") return result(site, owner, state);
    if (owner.protectedApp && (path === "/hosting/publish" || path === "/hosting/rollback"))
      throw new LiveError("forbidden", "Protected applications require a paired deployment.");
    if (path === "/hosting/delete") {
      await this.clear(site, owner);
      return result(site, owner, null);
    }
    if (path === "/hosting/reserve") {
      if (!state?.active && !state?.pending) {
        await this.save(site, { owner, reservedUntil: Date.now() + UPLOAD_TTL });
      }
      return result(site, owner, state);
    }
    if (body.expectedRelease !== undefined && body.expectedRelease !== (state?.active?.id ?? null)) {
      throw new LiveError("conflict", "The active release has changed.");
    }
    if (path === "/hosting/prepare") {
      const next = release(body);
      if (owner.isAnonymous) checkPreviewFiles(next.files);
      else next.ownerPublished = true;
      const pending = { ...next, until: Date.now() + UPLOAD_TTL, preview };
      const updated: State = { ...state, owner, pending, pausedAt: undefined, reservedUntil: undefined };
      // Replacing pending fences delayed writers. Keep at most two releases and
      // one bounded upload, including when a previous client disappeared.
      await this.save(site, updated);
      const existing = await this.collect(site, updated);
      return result(site, owner, updated, {
        uploadId: next.id, missing: this.missing(next, existing),
      });
    }
    if (path === "/hosting/revert") {
      if (!state?.previous?.backendRelease || !state.active?.backendRelease ||
          state.active.backendRelease !== body.expectedBackendRelease)
        throw new LiveError("conflict", "No matching paired release.");
      return this.commitPair(site, { ...state, owner }, body, grantId, true);
    }
    if (path === "/hosting/rollback") {
      if (!state?.previous) throw new LiveError("conflict", "No previous release.");
      const updated: State = { owner, active: state.previous, previous: state.active };
      await this.activate(site, updated);
      return result(site, owner, updated);
    }
    const pending = state?.pending;
    if (!upload && state?.active && state.active.id === body.uploadId) return result(site, owner, state);
    if (!state || !pending || pending.id !== (upload ? upload[1] : body.uploadId)
        || pending.until <= Date.now() || pending.preview !== preview || (preview && !owner.isAnonymous)) {
      throw new LiveError("conflict", "Upload expired or superseded. Prepare a new release.");
    }
    if (upload) {
      const hash = upload[2]!;
      const file = pending.files.find(f => f.sha256 === hash);
      if (!file || file.size !== bytes.length) throw new LiveError("invalid", "File does not match manifest.");
      screenUpload(bytes, !pending.ownerPublished);
      const blob = prefix(site) + "blobs/" + hash;
      const account = owner.account;
      const source = owner.id + ":site";
      const reservation = crypto.randomUUID();
      const existing = account && await this.ctx.storage.get<Record<string, number>>("meterFiles") || {};
      const growth = existing[hash] === bytes.length ? 0 : bytes.length;
      const reserved = !!(account && growth && account.mode !== "shadow");
      if (reserved) {
        await meter(this.env, account, { kind: "reserve", bytes: growth, id: reservation }, source);
      }
      try {
        await this.bucket.put(blob, bytes, {
          customMetadata: pending.ownerPublished ? { secretPolicy: "1" } : { previewPolicy: "1" },
        });
      } catch (err) {
        if (reserved) {
          await meter(this.env, account, { kind: "report", units: {}, settled: [reservation] }, source).catch(() => {});
        }
        throw err;
      }
      if (account) {
        existing[hash] = bytes.length;
        await this.ctx.storage.put("meterFiles", existing);
        await meter(this.env, account, { kind: "report", units: {}, settled: [reservation],
          snapshot: { files: Object.values(existing).reduce((a, b) => a + b, 0) } }, source);
      }
      return result(site, owner, state);
    }
    if (!pending.ownerPublished) checkPreviewFiles(pending.files);
    const existing = await this.collect(site, state);
    if (this.missing(pending, existing).length) throw new LiveError("conflict", "Release upload incomplete.");
    if (path === "/hosting/activate") return this.commitPair(site, { ...state, owner }, body, grantId, false);
    const { files, id, spa, ownerPublished } = pending;
    const backendVersion = body.backendVersion;
    if (backendVersion !== undefined && (typeof backendVersion !== "string" || backendVersion.length > 128))
      throw new LiveError("invalid", "Invalid backend version.");
    const updated: State = {
      owner,
      active: { files, id, spa, ownerPublished, backendVersion },
      previous: state.active,
    };
    await this.activate(site, updated);
    return result(site, owner, updated);
  }

  private async hub(owner: Owner, grantId?: string | null) {
    const project = await getProjectConfig(owner.slug, this.env, { bypassCache: true });
    const ns = this.env.LIVE_HUB;
    if (!ns || !project || project.id !== owner.id || project.status !== "active" ||
        project.isAnonymous || expired(project) || !!project.protectedApp !== !!owner.protectedApp)
      throw new LiveError("conflict", "Deployment target changed or unavailable.");
    if (grantId && !project.deployKeys?.some(key => key.id === grantId && Date.parse(key.expiresAt) > Date.now()))
      throw new LiveError("forbidden", "Deployment authorization expired.");
    const stub = ns.get(ns.idFromName(projectHubObjectName(owner.id, "global")));
    const headers = {
      [INTERNAL_CONTEXT_HEADER]: JSON.stringify(buildRuntimeContext(project, "global")),
      [INTERNAL_SECRET_AUTHED_HEADER]: "1",
      "content-type": "application/json",
    };
    return (action: "begin" | "commit" | "resolve", fence: ReleaseFence, backend?: unknown) =>
      stub.fetch(new Request("https://hub.internal/__live/fn/pair", {
        method: "POST", headers, body: JSON.stringify({ action, fence, backend }),
      }));
  }

  // Commit code, schema and a receipt together in the global hub. The R2
  // barrier contains only identities, never backend code or secrets. It also
  // pins both sets of blobs until a failed or interrupted request is resolved.
  private async commitPair(site: string, state: State, body: Record<string, unknown>, grantId: string | null, revert: boolean) {
    const expected = body.expectedBackendRelease;
    if (state.owner.isAnonymous || body.expectedRelease === undefined ||
        (expected !== null && (typeof expected !== "string" || !/^[a-f0-9-]{36}$/.test(expected))))
      throw new LiveError("invalid", "Expected both current release IDs.");
    const backend = body.backend as { expectedDeployment?: unknown; env?: unknown; schema?: { allowBreaking?: boolean } } | undefined;
    if (!revert && (!backend || backend.expectedDeployment === undefined))
      throw new LiveError("invalid", "Expected the current deployment version.");
    if (grantId && (backend?.env !== undefined || backend?.schema?.allowBreaking))
      throw new LiveError("forbidden", "Deployment grants cannot replace secrets or allow breaking migrations.");
    const fence: ReleaseFence = {
      operation: crypto.randomUUID(), expectedBackendRelease: expected, revert,
      ...(revert && { previousBackendRelease: state.previous!.backendRelease }),
    };
    const rpc = await this.hub(state.owner, grantId);
    const begin = await rpc("begin", fence);
    if (!begin.ok) return begin;
    const blocked = { ...state, transition: fence };
    await this.save(site, blocked);
    const response = await rpc("commit", fence, revert ? undefined : backend).catch(() => null);
    const commit = response?.ok ? await response.json<Commit>().catch(() => null) : null;
    if (!commit?.release || !commit.version) {
      const resolved = await this.recover(site, blocked);
      if (resolved.active?.id !== state.active?.id) return result(site, state.owner, resolved, { recovered: true });
      if (response && !response.ok) return response;
      throw new LiveError("unavailable", "Activation unconfirmed. Inspect the release before retrying.");
    }
    const updated = this.committed(blocked, commit);
    await this.activate(site, updated);
    return result(site, state.owner, updated, { backend: commit });
  }

  private committed(state: State, commit: Commit): State {
    const target = state.transition!.revert ? state.previous : state.pending;
    if (!target?.ownerPublished || !commit.release || !commit.version)
      throw new LiveError("conflict", "Incomplete activation record.");
    const { id, files, spa, ownerPublished } = target;
    return {
      owner: state.owner, previous: state.active, pausedAt: state.pausedAt,
      active: { id, files, spa, ownerPublished, backendVersion: commit.version, backendRelease: commit.release },
    };
  }

  private async recover(site: string, state: State): Promise<State> {
    const rpc = await this.hub(state.owner);
    const response = await rpc("resolve", state.transition!);
    if (!response.ok) throw new LiveError("unavailable", "Release reconciliation pending.");
    const { committed } = await response.json<{ committed: Commit | null }>();
    if (committed === undefined) throw new LiveError("unavailable", "Release reconciliation pending.");
    const updated = committed ? this.committed(state, committed) : { ...state, transition: undefined };
    await this.activate(site, updated);
    return updated;
  }

  private async activate(site: string, updated: State) {
    await this.save(site, updated);
    try {
      await this.collect(site, updated);
    } catch {
      // The pointer already committed. Retry unreferenced blob cleanup
      // independently so a failed cleanup cannot trigger a second rollback.
      await this.setBusinessAlarm(Math.min(Date.now() + 60_000,
        updated.owner.expiresAt ? Date.parse(updated.owner.expiresAt) : Infinity));
    }
  }

  private missing(release: Release, existing: Map<string, number>) {
    return [...new Set(release.files.filter(f => existing.get(f.sha256) !== f.size).map(f => f.sha256))];
  }

  private async save(site: string, state: State) {
    await this.ctx.storage.put("site", site);
    const at = Math.min(state.transition ? Date.now() + 60_000 : state.reservedUntil ?? state.pending?.until ?? Infinity, state.owner.expiresAt ? Date.parse(state.owner.expiresAt) : Infinity);
    if (Number.isFinite(at)) {
      await this.setBusinessAlarm(Math.max(Date.now() + 1000, at));
    }
    // A reservation, manifest and activation can arrive within a second.
    // R2 throttles rapid writes to the same key. Only retry the same content
    // while still holding the project lock, never a newer release.
    const key = prefix(site) + "state.json";
    const content = JSON.stringify(state);
    for (let attempt = 0; ; attempt++) {
      try {
        await this.bucket.put(key, content);
        break;
      } catch (error) {
        if (attempt >= 2) throw error;
        await new Promise(resolve => setTimeout(resolve, 1050 * (attempt + 1)));
      }
    }
    // Leave any recovery alarm armed until the new pointer is durable.
    if (!Number.isFinite(at)) {
      await this.ctx.storage.delete("businessAlarmAt");
      if (!(await this.ctx.storage.get<boolean>("readFlushAlarm"))) await this.ctx.storage.deleteAlarm();
    }
  }

  private async collect(site: string, state: State | null) {
    const root = prefix(site) + "blobs/";
    const keep = new Set([state?.active, state?.previous, state?.pending].flatMap(r => r?.files.map(f => f.sha256) ?? []));
    const found = new Map<string, number>();
    const remove: string[] = [];
    let cursor: string | undefined;
    do {
      // An unscreened legacy blob must be re-uploaded before it can be
      // included in a release, even if its digest matches. A preview scan
      // includes the secret check required for owner-published releases.
      const page: R2Objects = await this.bucket.list({ prefix: root, cursor, limit: 1000,
        ...(state?.pending && { include: ["customMetadata" as const] }) });
      for (const obj of page.objects) {
        const hash = obj.key.slice(root.length);
        if (!keep.has(hash)) remove.push(obj.key);
        else if (!state?.pending || obj.customMetadata?.previewPolicy === "1"
          || (state.pending.ownerPublished && obj.customMetadata?.secretPolicy === "1")) {
          found.set(hash, obj.size);
        }
      }
      cursor = page.truncated ? page.cursor : undefined;
    } while (cursor);
    for (let i = 0; i < remove.length; i += 1000) await this.bucket.delete(remove.slice(i, i + 1000));
    if (state?.owner.account) {
      await this.ctx.storage.put("meterFiles", Object.fromEntries(found));
      const files = [...found.values()].reduce((sum, size) => sum + size, 0);
      await meter(this.env, state.owner.account, { kind: "report", units: {}, snapshot: { files } }, state.owner.id + ":site");
    }
    return found;
  }

  private async clear(site: string, owner?: Owner) {
    await this.flushReadUsage().catch(() => {});
    const pendingOwner = owner ?? await this.ctx.storage.get<Owner>("clearOwner");
    if (pendingOwner?.account) {
      await this.ctx.storage.put("clearOwner", pendingOwner);
    }
    await this.bucket.delete(prefix(site) + "state.json");
    await this.collect(site, null);
    await this.ctx.storage.delete("meterFiles");
    if (pendingOwner?.account) {
      try {
        await meter(this.env, pendingOwner.account, { kind: "report", units: {}, snapshot: { files: 0 } }, pendingOwner.id + ":site");
      } catch (err) {
        // Keep site + clearOwner and retry via alarm so abandoned uploads
        // never leak ghost R2 storage billing on a transient usage RPC failure.
        await this.ctx.storage.put("site", site);
        await this.setBusinessAlarm(Date.now() + 60_000);
        throw err;
      }
      await this.ctx.storage.delete("clearOwner");
    }
    await this.ctx.storage.delete("readFlushAlarm");
    await this.ctx.storage.delete("businessAlarmAt");
    await this.ctx.storage.deleteAlarm();
    await this.ctx.storage.delete("site");
  }

  async alarm() {
    const readFlushAlarm = Boolean(await this.ctx.storage.get<boolean>("readFlushAlarm"));
    await this.persistDirtyReadUsage(false).catch(() => {});
    await this.readBatch.flushOpen().catch(() => {});
    if (readFlushAlarm) {
      await this.ctx.storage.delete("readFlushAlarm");
      const businessAlarmAt = await this.ctx.storage.get<number>("businessAlarmAt");
      if (businessAlarmAt === undefined) {
        // Idle read-flush wake on a site with no scheduled business alarm: ZERO R2 calls.
        return;
      }
      if (businessAlarmAt > Date.now()) {
        // Future business alarm not yet due: re-arm it and return with ZERO R2 calls.
        await this.ctx.storage.setAlarm(businessAlarmAt);
        return;
      }
    }
    await this.ctx.blockConcurrencyWhile(async () => {
      await this.ctx.storage.delete("businessAlarmAt");
      const site = await this.ctx.storage.get<string>("site");
      if (!site) return;
      const state = await readState(this.bucket, site);
      if (!state || await this.ctx.storage.get("purged")) return this.clear(site);
      if (expired(state.owner)) {
        // Serving stops immediately, but a claim started before expiry can still
        // be committing. Only a fresh, matching sandbox may authorize deletion.
        const current = await getProjectConfig(state.owner.slug, this.env, { bypassCache: true }).catch(() => null);
        const expiresAt = Date.parse(current?.expiresAt ?? "");
        if (!current || current.id !== state.owner.id || current.slug !== state.owner.slug ||
            (current.isAnonymous ? !Number.isFinite(expiresAt) :
              !!current.expiresAt && !(current.protectedApp && state.owner.protectedApp && Number.isFinite(expiresAt)))) {
          await this.setBusinessAlarm(Date.now() + CONFIG_RETRY_MS);
          return;
        }
        if (Number.isFinite(expiresAt) && expiresAt <= Date.now()) {
          if (expiresAt + CLAIM_GRACE_MS <= Date.now()) return this.clear(site, state.owner);
          await this.setBusinessAlarm(expiresAt + CLAIM_GRACE_MS);
          return;
        }
        state.owner = { protectedApp: current.protectedApp, hostedLabel: current.hostedLabel, account: current.account, tier: current.tier, id: current.id, slug: current.slug, expiresAt: current.expiresAt, isAnonymous: current.isAnonymous };
      }
      if (state.transition) {
        try { await this.recover(site, state); }
        catch { await this.setBusinessAlarm(Date.now() + 60_000); }
        return;
      }
      if (state.pending && state.pending.until <= Date.now()) delete state.pending;
      if (!state.active && !state.pending && (state.reservedUntil ?? 0) <= Date.now()) return this.clear(site, state.owner);
      await this.save(site, state);
      await this.collect(site, state);
    });
  }
}

const MIME = new Map(Object.entries({
  html: "text/html; charset=utf-8", css: "text/css; charset=utf-8",
  js: "text/javascript; charset=utf-8", mjs: "text/javascript; charset=utf-8",
  json: "application/json", webmanifest: "application/manifest+json",
  glb: "model/gltf-binary", gltf: "model/gltf+json", ktx2: "image/ktx2",
  wasm: "application/wasm", txt: "text/plain; charset=utf-8", xml: "application/xml",
  svg: "image/svg+xml", ico: "image/x-icon", jpg: "image/jpeg", jpeg: "image/jpeg",
  avif: "image/avif", png: "image/png", gif: "image/gif", webp: "image/webp",
  woff: "font/woff", woff2: "font/woff2", ttf: "font/ttf", otf: "font/otf",
  pdf: "application/pdf", mp4: "video/mp4", webm: "video/webm", mp3: "audio/mpeg",
  ogg: "audio/ogg", wav: "audio/wav",
}));

// Public service entrypoint. A fresh pointer read gates *every* file including
// immutable assets, so a deleted project never keeps serving from the edge cache.
export async function serveHosted(request: Request, env: LiveEnv): Promise<Response> {
  const url = new URL(request.url);
  const headers = new Headers({
    "cache-control": "no-store",
    "content-type": "text/plain; charset=utf-8",
    "x-content-type-options": "nosniff",
    "referrer-policy": "no-referrer",
    "x-robots-tag": "noindex, nofollow, noarchive",
    "cross-origin-opener-policy": "same-origin-allow-popups",
  });
  const reply = (status: number, message: string) =>
    new Response(request.method === "HEAD" ? null : message, { status, headers });
  const notFound = () => reply(404, "Application or file not found.");
  if (request.method !== "GET" && request.method !== "HEAD") return reply(405, "Method not allowed.");
  if (request.headers.has("service-worker") || request.headers.get("sec-fetch-dest") === "serviceworker") {
    return reply(403, "Service workers are disabled on shareable origins.");
  }
  const label = url.hostname.slice(0, -DOMAIN.length);
  // Only the service binding can supply a route hint. The id selects storage,
  // never authority. Validate the actual host against the control plane below.
  const hint = request.headers.get("x-durango-hosted-project");
  const legacy = label.replace(/^amdp-/, "amd-");
  const named = !SITE.test(legacy);
  if (url.origin !== origin(label) || (named && !hint)) return notFound();
  const site = named ? await siteLabel(hint!) : legacy;
  const guest = !named && label !== site;
  const bucket = env.STORAGE_BUCKET;
  if (!bucket) return reply(503, "Hosting unavailable.");
  try {
    const state = await readState(bucket, site);
    if (!state) return notFound();
    // A suspension notification wins even if this location's positive cache is stale.
    if (state.pausedAt && state.pausedAt + DEFAULT_CONFIG_CACHE_TTL_MS > Date.now()) return notFound();
    const project = await getProjectConfig(state.owner.slug, env);
    if (!project || project.id !== state.owner.id || project.status !== "active") return notFound();
    if (named && (project.id !== hint || project.hostedLabel !== label)) return notFound();
    if (expired(project)) return reply(410, "This preview has expired.");
    const bill = (bytes: number) => chargeRead(env, project, request.method === "HEAD" ? 0 : bytes, site);
    const text = async (status: number, message: string) =>
      (await bill(new TextEncoder().encode(message).byteLength)) ?? reply(status, message);
    let path: string;
    try { path = decodeURIComponent(url.pathname.slice(1)); }
    catch { return notFound(); }
    if (state.transition) {
      headers.set("retry-after", "3");
      return reply(503, "Application release in progress.");
    }
    const active = state.active;
    if (!active) {
      if (guest || (state.reservedUntil ?? state.pending?.until ?? 0) <= Date.now() || path) return notFound();
      headers.set("content-type", "text/html; charset=utf-8");
      headers.set("retry-after", "3");
      return await text(202, '<!doctype html><meta charset="utf-8"><meta http-equiv="refresh" content="3"><title>Preparing preview</title><p>Preparing your preview…</p>');
    }
    headers.set("x-andromedus-release", active.id);
    if (path === "__andromedus/report") {
      const report = await reportLink(env, project.slug, active.id);
      if (!report) return reply(503, "Reporting unavailable.");
      // Reporting must still work after a site exhausts its serving budget.
      headers.set("location", report);
      return new Response(null, { status: 303, headers });
    }
    const restricted = project.isAnonymous || !active.ownerPublished;
    if (guest && !restricted) return notFound();
    if (restricted && project.isAnonymous !== false && !env.DURANGO_LIVE_CONTROL_SECRET?.trim()) return reply(503, "Preview unavailable.");
    if (path === "__andromedus/release") return await text(200, active.id);
    const directory = !path || path.endsWith("/");
    if (directory) path += "index.html";
    if (!validPath(path)) return notFound();
    let file = active.files.find(f => f.path === path);
    if (!file && (directory || !path.split("/").pop()?.includes("."))) {
      if (!directory) file = active.files.find(f => f.path === path + "/index.html" || f.path === path + ".html");
      if (!file && active.spa && request.headers.get("accept")?.includes("text/html")) {
        file = active.files.find(f => f.path === "index.html");
      }
    }
    if (!file) return notFound();
    const key = prefix(site) + "blobs/" + file.sha256;
    const mime = MIME.get(file.path.split(".").pop()!.toLowerCase()) ?? "application/octet-stream";
    const html = mime.startsWith("text/html");
    if (restricted) {
      if (!guest) {
        if (!html) return notFound();
        // Claim removes the notice, but never elevates pre-claim scripts to
        // the owner origin. Keep their existing frame, CSP and storage.
        const claimed = project.isAnonymous === false;
        const report = claimed ? null : await reportLink(env, project.slug, active.id);
        if (!claimed && !report) return reply(503, "Preview unavailable.");
        headers.set("link", '</__andromedus/report>; rel="help"; title="Report abuse"');
        const child = origin(site.replace(/^amd-/, "amdp-"));
        return await text(200, previewShell(headers, child, report, project.hostedLabel || project.slug));
      }
      // The only navigable entry is the platform shell. The frame and its
      // same-origin resources have separate CSP and no platform credentials.
      const dest = request.headers.get("sec-fetch-dest");
      if (dest === "document" || (html && dest !== "iframe" && dest !== "empty")) {
        return reply(403, "Open this preview through its original share link.");
      }
      const parents = [origin(site)];
      if (project.hostedLabel) parents.push(origin(project.hostedLabel));
      previewPolicy(headers, parents.join(" "), project.slug, env);
    }
    if (html) headers.set("link", '</__andromedus/report>; rel="help"; title="Report abuse"');
    const denied = await bill(file.size);
    if (denied) return denied;
    headers.set("content-type", mime);
    headers.set("content-length", String(file.size));
    if (request.method === "HEAD") return new Response(null, { headers });
    const object = await bucket.get(key);
    if (!object) {
      headers.delete("content-length");
      headers.set("content-type", "text/plain");
      return notFound();
    }
    return new Response(object.body, { headers });
  } catch {
    return reply(503, "Hosting temporarily unavailable.");
  }
}
