import {
  applyDocOps, DOC_CLOSE, DOC_MAX_BYTES, DOC_MAX_OPS, docBytes, DocLog, diffDoc, isDocObject, parseDocId, parseDocOps,
  type DocObject, type DocOp, type DocServerMessage, type DocValue,
} from "./doc-engine.js";
import { createIndexedDBStorage, type AsyncOfflineStorage } from "./offline-storage.js";
import { AndromedusError, type LiveErrorCode, type LiveLifecycleAdapter, type WebSocketLike } from "./types.js";

/**
 * - `loading`: nothing to show yet.
 * - `live`: connected, changes arrive as they happen.
 * - `offline`: working from the last known document. Changes are kept and sent later.
 * - `denied`: this user cannot open the document.
 * - `closed`: `close()` was called.
 */
export type LiveDocStatus = "loading" | "live" | "offline" | "denied" | "closed";

export interface LiveDocOptions {
  /**
   * Keeps the document and unsent changes on this device, so both survive a
   * reload without a connection. `true` uses IndexedDB. Pass AsyncStorage in
   * React Native.
   */
  persist?: boolean | AsyncOfflineStorage;
  /** Shortest time between two messages, in milliseconds (default 250, at least 50). */
  flushMs?: number;
}

export interface LiveDocSnapshot<T> {
  data: T;
  status: LiveDocStatus;
  error: AndromedusError | null;
}

/** What a document needs from its client. */
export interface LiveDocHost {
  /** Identifies the server and project in local storage. Never a credential. */
  scope: string;
  /** Resolve the subject before reading any local data or opening a socket. */
  authorize?(): Promise<string | null>;
  lifecycle: LiveLifecycleAdapter | null;
  connect(id: string, clients: string[]): Promise<WebSocketLike>;
  closed(): void;
}

interface Batch { c: string; n: number; ops: DocOp[]; folded: boolean }
type StoredBatch = Pick<Batch, "c" | "n" | "ops">;
interface StoredDocument { version: number; data: DocObject; folded: Record<string, number> }

const MAX_UNSAVED_BATCHES = 64;
const PING_MS = 25_000, PONG_MS = 10_000;
const QUEUE_WRITE_MS = 250, DATA_WRITE_MS = 3_000;
const LINGER_MS = 1_000, CLOSE_WAIT_MS = 5_000;

/**
 * A JSON document that stays in step with every other copy of it. Read
 * `data`, call `change`, and the rest happens in the background.
 */
export class LiveDoc<T extends object = DocObject> {
  readonly id: string;
  /** Resolves once there is a document to show, from the server or this device. */
  readonly ready: Promise<void>;

  /** What the server has applied, in its order. */
  private confirmed: DocObject = {};
  /** `confirmed` with everything of ours that is not in it yet. */
  private visible: DocObject = {};
  /** Never lower than the real size of `visible`. */
  private bytes = 2;
  private serverVersion = 0;
  private readOnly = false;
  private readonly client = randomId();
  private sequence = 0;
  /** Sent, or about to be, and not confirmed to be on disk. Oldest first. */
  private batches: Batch[] = [];
  private queue = new DocLog();
  private folded: Record<string, number> = {};

  private socket?: WebSocketLike;
  private connecting = false;
  /** The current connection has delivered the document. */
  private live = false;
  private hasData = false;
  private ended?: "denied" | "closed";
  private problem: AndromedusError | null = null;
  private attempts = 0;
  private lastFlush = 0;
  private lastHeard = 0;
  private flushTimer?: Timer;
  private retryTimer?: Timer;
  private pingTimer?: Timer;
  private pongTimer?: Timer;
  private lingerTimer?: Timer;
  private unsubscribe?: () => void;

  private storage?: AsyncOfflineStorage;
  private storageKey = "";
  private initialized = false;
  private writeTimer?: Timer;
  private writing: Promise<void> = Promise.resolve();
  private dataWrittenAt = 0;
  private dataChanged = false;
  private queueStored = false;
  /** On the server's disk, but newer than the document stored here. */
  private tail: StoredBatch[] = [];
  private unlock?: () => void;

  private listeners = new Set<() => void>();
  private waiters: { resolve(): void; reject(error: AndromedusError): void }[] = [];
  private current: LiveDocSnapshot<T>;
  private markReady!: () => void;
  private references = 1;
  private readonly flushMs: number;

  constructor(id: string, private host: LiveDocHost, options: LiveDocOptions = {}) {
    try { this.id = parseDocId(id).id; }
    catch (error) { throw new AndromedusError("invalid", (error as Error).message); }
    this.flushMs = Math.max(50, options.flushMs ?? 250);
    if (options.persist === true) this.storage = typeof indexedDB === "undefined" ? undefined : createIndexedDBStorage("andromedus-docs");
    else if (options.persist) this.storage = options.persist;
    this.current = this.takeSnapshot();
    this.ready = new Promise(resolve => { this.markReady = resolve; });
    this.unsubscribe = host.lifecycle?.subscribe({
      onOnline: () => this.wake(),
      onForeground: () => this.wake(),
      onBackground: () => { this.flush(); void this.write(true); },
      onOffline: () => this.check(),
    });
    void this.connect();
  }

  // ---- reading ------------------------------------------------------------

  /** The document as this client sees it. Never modified, only replaced. */
  get data(): T { return this.visible as T; }
  get status(): LiveDocStatus { return this.current.status; }
  /** Why it is not connected, or why the last change was refused. */
  get error(): AndromedusError | null { return this.problem; }
  /** Zero until something has been saved in the document. */
  get version(): number { return this.serverVersion; }
  /** True while a change of ours is not on the server's disk yet. */
  get pending(): boolean { return this.queue.size > 0 || this.batches.length > 0; }
  /** Stable until something changes, for state libraries. */
  readonly getSnapshot = (): LiveDocSnapshot<T> => this.current;

  /** Calls back after every change to `data` or `status`. */
  readonly subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  };

  // ---- changing -----------------------------------------------------------

  /**
   * Edits the document. Only the fields that end up different are sent.
   * When two people change the same field, the latest change wins. Lists
   * count as one field, so keep things people edit together in objects.
   */
  change(edit: (draft: T) => void): void {
    this.enqueue(recordChanges(this.visible, edit as (draft: DocObject) => void));
  }

  /** Makes the document equal to `value`, sending only the differences. */
  set(value: T): void {
    const next = toJson(value);
    if (!isDocObject(next)) throw new AndromedusError("invalid", "A document is an object.");
    this.enqueue(diffDoc(this.visible, next));
  }

  /** Adds to a number, so that everyone's additions count: `add(["coins"], 5)`. */
  add(path: string | readonly string[], amount: number): void {
    this.enqueue([{ p: typeof path === "string" ? [path] : [...path], add: amount }]);
  }

  /** Resolves when every change so far is on the server's disk. */
  saved(): Promise<void> {
    if (!this.pending) return Promise.resolve();
    if (this.ended) return Promise.reject(this.problem ?? new AndromedusError("unavailable", "The document is closed."));
    this.flush();
    return new Promise((resolve, reject) => this.waiters.push({ resolve, reject }));
  }

  /** Sends what is left and disconnects. */
  close(): void {
    if (--this.references > 0) return;
    // Long enough for a component that unmounts and mounts again.
    this.lingerTimer ??= setTimeout(() => {
      const end = () => { if (this.references <= 0) this.end("closed"); };
      const limit = setTimeout(end, CLOSE_WAIT_MS);
      this.saved().catch(() => {}).then(() => { clearTimeout(limit); end(); });
    }, LINGER_MS);
  }

  /** Another user of the same document. @internal */
  retain(): this {
    this.references = Math.max(0, this.references) + 1;
    clearTimeout(this.lingerTimer);
    this.lingerTimer = undefined;
    return this;
  }

  /** Stops at once. Unsent changes stay on the device if `persist` is on. @internal */
  dispose(): void {
    void this.write(true);
    this.end("closed");
  }

  private enqueue(ops: DocOp[]) {
    if (!ops.length) return;
    if (this.ended) throw new AndromedusError("unavailable", "The document is closed.");
    if (this.readOnly) throw new AndromedusError("forbidden", "This document is read-only.");
    try { parseDocOps(ops); }
    catch (error) { throw new AndromedusError("invalid", (error as Error).message); }
    const next = applyDocOps(this.visible, ops);
    if (next === this.visible) return;
    let bytes = this.bytes + docBytes(JSON.stringify(ops)) + ops.reduce((sum, op) => sum + 3 * op.p.length + 24, 0);
    // The same limit as the server, but here the caller can still react.
    if (bytes > DOC_MAX_BYTES) bytes = docBytes(JSON.stringify(next));
    if (bytes > DOC_MAX_BYTES)
      throw new AndromedusError("payload_too_large", `A document can be at most ${DOC_MAX_BYTES / 1024 / 1024} MiB.`);
    this.bytes = bytes;
    this.visible = next;
    this.queue.push(ops);
    this.changed();
    this.flushSoon();
    this.writeSoon();
  }

  // ---- sending ------------------------------------------------------------

  private flushSoon() {
    if (this.flushTimer || !this.live) return;
    this.flushTimer = setTimeout(() => this.flush(), Math.max(0, this.lastFlush + this.flushMs - Date.now()));
  }

  private flush() {
    clearTimeout(this.flushTimer);
    this.flushTimer = undefined;
    // While the server is behind, changes to the same fields keep merging.
    if (!this.live || !this.queue.size || this.batches.length >= MAX_UNSAVED_BATCHES) return;
    this.lastFlush = Date.now();
    const ops = this.queue.list();
    this.queue.clear();
    let start = 0, size = 0;
    const seal = (end: number) => {
      const batch: Batch = { c: this.client, n: ++this.sequence, ops: ops.slice(start, end), folded: false };
      this.batches.push(batch);
      this.transmit(batch);
      start = end;
      size = 0;
    };
    if (ops.length > 100) ops.forEach((op, i) => {
      const bytes = docBytes(JSON.stringify(op)) + 1;
      if (i > start && (i - start >= DOC_MAX_OPS || size + bytes > DOC_MAX_BYTES)) seal(i);
      size += bytes;
    });
    seal(ops.length);
  }

  private transmit({ c, n, ops }: Batch) {
    try { this.socket?.send(JSON.stringify({ t: "change", c, n, ops })); }
    catch { /* The connection is closing. Everything unsaved is sent again. */ }
  }

  // ---- receiving ----------------------------------------------------------

  private receive(message: DocServerMessage, characters: number) {
    // At most three bytes each. Measured properly once it gets close.
    this.bytes += characters * 3;
    switch (message.t) {
      case "state": {
        this.confirmed = message.data;
        this.serverVersion = message.v;
        this.readOnly = message.ro === true;
        this.folded = { ...message.seen };
        this.tail = [];
        this.batches = this.batches.filter(batch => {
          batch.folded = batch.n <= (message.seen[batch.c] ?? 0);
          return batch.n > (message.saved[batch.c] ?? 0);
        });
        const first = !this.live;
        this.live = this.hasData = true;
        this.attempts = 0;
        this.problem = null;
        this.rebuild();
        if (first) for (const batch of this.batches) if (!batch.folded) this.transmit(batch);
        this.markReady();
        this.flush();
        break;
      }
      case "changes": {
        let foreign = false;
        const owned = new WeakSet<object>();
        for (const [c, n, ops] of message.b) {
          const next = this.batches.find(batch => !batch.folded);
          const mine = next?.c === c && next.n === n ? next : this.batches.find(batch => !batch.folded && batch.c === c && batch.n === n);
          this.confirmed = applyDocOps(this.confirmed, ops, owned);
          this.serverVersion++;
          if (mine) this.fold(mine);
          // Ours, in the order we made them, is what we already show.
          if (!mine || mine !== next) foreign = true;
        }
        if (foreign) this.rebuild();
        break;
      }
      case "ok":
      case "saved":
        for (const batch of this.batches) {
          if (batch.folded || !message.b.some(([c, n]) => c === batch.c && batch.n <= n)) continue;
          this.confirmed = applyDocOps(this.confirmed, batch.ops);
          this.serverVersion++;
          this.fold(batch);
        }
        if (message.t === "ok") break;
        this.batches = this.batches.filter(({ c, n, ops }) => {
          const done = message.b.some(([client, last]) => client === c && n <= last);
          if (done && this.storage) this.tail.push({ c, n, ops });
          return !done;
        });
        if (this.queue.size) this.flushSoon();
        break;
      case "reject":
        this.batches = this.batches.filter(batch => batch.c !== message.c || batch.n !== message.n);
        this.fail(new AndromedusError(message.error as LiveErrorCode, message.message));
        this.rebuild();
        break;
      default:
        return; // From a newer server.
    }
    this.dataChanged = true;
    this.settle();
    this.changed();
    this.writeSoon();
  }

  private fold(batch: Batch) {
    batch.folded = true;
    this.folded[batch.c] = batch.n;
  }

  private rebuild() {
    const ours = this.batches.filter(batch => !batch.folded).flatMap(batch => batch.ops).concat(this.queue.list());
    this.visible = ours.length ? applyDocOps(this.confirmed, ours) : this.confirmed;
  }

  /** Answers `saved()` when nothing is left to save. */
  private settle() {
    if (this.pending) return;
    for (const waiter of this.waiters.splice(0)) waiter.resolve();
  }

  private fail(error: AndromedusError) {
    this.problem = error;
    for (const waiter of this.waiters.splice(0)) waiter.reject(error);
  }

  private takeSnapshot(): LiveDocSnapshot<T> {
    const status = this.ended ?? (this.live ? "live" : this.hasData ? "offline" : "loading");
    return { data: this.visible as T, status, error: this.problem };
  }

  private changed() {
    const next = this.takeSnapshot(), before = this.current;
    if (next.data === before.data && next.status === before.status && next.error === before.error) return;
    this.current = next;
    for (const listener of [...this.listeners]) {
      try { listener(); }
      catch (error) { setTimeout(() => { throw error; }); }
    }
  }

  // ---- connection ---------------------------------------------------------

  private async start(subject: string | null) {
    if (!subject) this.storage = undefined;
    this.storageKey = "andromedus:doc:v2:" + JSON.stringify([this.host.scope, subject, this.id]);
    if (this.storage) {
      // A blocked database must not keep the document from opening.
      let timer: Timer | undefined;
      await Promise.race([this.restore(), new Promise<void>(resolve => { timer = setTimeout(() => { this.storage = undefined; resolve(); }, 2_000); })])
        .catch(() => { this.storage = undefined; });
      clearTimeout(timer);
    }
  }

  private async connect() {
    if (this.socket || this.connecting || this.ended) return;
    clearTimeout(this.retryTimer);
    this.retryTimer = undefined;
    this.connecting = true;
    let socket: WebSocketLike;
    try {
      const subject = this.host.authorize ? await this.host.authorize() : "local";
      if (this.ended) return;
      if (!this.initialized) {
        this.initialized = true;
        await this.start(subject);
        if (this.ended) return;
      }
      socket = await this.host.connect(this.id, [...new Set([this.client, ...this.batches.map(batch => batch.c)])]);
    } catch (error) {
      this.connecting = false;
      if (this.ended) return;
      this.problem = error instanceof AndromedusError ? error : new AndromedusError("network", "Could not connect.", { cause: error });
      this.retry();
      return this.changed();
    }
    this.connecting = false;
    if (this.ended) return socket.close(1000, "closed");
    this.socket = socket;
    this.lastHeard = 0;
    socket.addEventListener("message", event => {
      if (socket !== this.socket) return;
      this.lastHeard = Date.now();
      if (typeof event.data !== "string" || event.data === "pong") return;
      let message: DocServerMessage;
      try { message = JSON.parse(event.data) as DocServerMessage; } catch { return; }
      this.receive(message, event.data.length);
    });
    socket.addEventListener("close", event => { if (socket === this.socket) this.lost(event.code ?? 1006, event.reason ?? ""); });
    socket.addEventListener("error", () => { if (socket === this.socket && socket.readyState === 3) this.lost(1006, ""); });
    this.pingTimer = setInterval(() => this.check(), PING_MS);
    unref(this.pingTimer);
    // A connection that never opens has to give way to the next attempt too.
    this.check();
  }

  /** Finds out whether a quiet connection still works. */
  private check() {
    const socket = this.socket;
    if (!socket || this.pongTimer) return;
    const asked = Date.now();
    if (socket.readyState === 1) {
      try { socket.send("ping"); } catch { /* The timer below notices. */ }
    }
    this.pongTimer = setTimeout(() => {
      this.pongTimer = undefined;
      if (socket === this.socket && this.lastHeard < asked) this.lost(1006, "");
    }, PONG_MS);
    unref(this.pongTimer);
  }

  private wake() {
    if (this.socket) return this.check();
    this.attempts = 0;
    void this.connect();
  }

  private drop() {
    const socket = this.socket;
    this.socket = undefined;
    this.live = false;
    clearInterval(this.pingTimer);
    clearTimeout(this.pongTimer);
    clearTimeout(this.flushTimer);
    this.pongTimer = this.flushTimer = undefined;
    try { socket?.close(1000, "closed"); } catch { /* Already closed. */ }
  }

  private lost(code: number, reason: string) {
    this.drop();
    if (code === DOC_CLOSE.forbidden || code === DOC_CLOSE.invalid) {
      this.fail(new AndromedusError(code === DOC_CLOSE.forbidden ? "forbidden" : "invalid", reason || "No access to this document."));
      return this.end("denied");
    }
    if (code === DOC_CLOSE.unauthorized) this.problem = new AndromedusError("unauthorized", reason || "Sign in again.");
    else if (code === DOC_CLOSE.busy) this.problem = new AndromedusError("limit_exceeded", reason || "The server is busy.");
    this.retry(code === DOC_CLOSE.busy ? 5_000 : 0);
    this.changed();
  }

  private retry(atLeast = 0) {
    if (this.ended || this.retryTimer) return;
    const wait = Math.min(30_000, 500 * 2 ** Math.min(this.attempts++, 6));
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      void this.connect();
    }, Math.max(atLeast, wait * (0.5 + Math.random() / 2)));
  }

  private end(how: "denied" | "closed") {
    if (this.ended === "closed") return;
    this.ended = how;
    this.visible = {};
    this.drop();
    clearTimeout(this.retryTimer);
    this.retryTimer = undefined;
    if (how === "closed") {
      clearTimeout(this.lingerTimer);
      this.unsubscribe?.();
      if (this.waiters.length) this.fail(new AndromedusError("unavailable", "The document was closed before everything was saved."));
      const unlock = () => this.unlock?.();
      void this.write(true).then(unlock, unlock);
      this.host.closed();
    }
    this.changed();
  }

  // ---- this device --------------------------------------------------------

  private async restore() {
    const storage = this.storage!;
    const mine = this.storageKey + ":queue:";
    // Held for as long as this page lives, so no other page takes our queue.
    this.unlock = await holdLock(mine + this.client);
    const stored = await storage.getItem(this.storageKey + ":data");
    if (this.ended || !this.storage) return;
    if (stored && !this.hasData) {
      const { version, data, folded } = JSON.parse(stored) as StoredDocument;
      this.confirmed = data;
      this.serverVersion = version;
      this.folded = folded;
      this.hasData = true;
    }
    // The server accepts 16 clients on one connection. Others keep waiting.
    for (const key of (await storage.getAllKeys()).filter(key => key.startsWith(mine) && key !== mine + this.client).slice(0, 15)) {
      await withFreeLock(key, async () => {
        const raw = await storage.getItem(key);
        if (!raw || this.ended || !this.storage) return;
        const found = (JSON.parse(raw) as StoredBatch[]).map(batch => ({ ...batch, folded: batch.n <= (this.folded[batch.c] ?? 0) }));
        const at = this.batches.findIndex(batch => batch.c === this.client);
        this.batches.splice(at < 0 ? this.batches.length : at, 0, ...found);
        // Ours first: a crash here leaves two copies, never none.
        await this.write(false, () => storage.removeItem(key));
      });
    }
    if (this.ended || !this.storage) return;
    this.rebuild();
    this.bytes = docBytes(JSON.stringify(this.visible));
    if (this.hasData) this.markReady();
    this.changed();
  }

  private writeSoon() {
    if (!this.storage || this.writeTimer || this.ended === "closed") return;
    this.writeTimer = setTimeout(() => void this.write(), QUEUE_WRITE_MS);
  }

  private write(everything = false, afterCopy?: () => Promise<void>): Promise<void> {
    clearTimeout(this.writeTimer);
    this.writeTimer = undefined;
    const storage = this.storage;
    if (!storage || !this.storageKey) return Promise.resolve();
    return this.writing = this.writing.then(async () => {
      if (this.dataChanged && this.hasData && (everything || Date.now() - this.dataWrittenAt >= DATA_WRITE_MS)) {
        const record: StoredDocument = { version: this.serverVersion, data: this.confirmed, folded: { ...this.folded } };
        const tail = this.tail;
        this.tail = [];
        this.dataChanged = false;
        this.dataWrittenAt = Date.now();
        try { await storage.setItem(this.storageKey + ":data", JSON.stringify(record)); }
        catch (error) { this.tail = [...tail, ...this.tail]; this.dataChanged = true; throw error; }
      }
      const queue: StoredBatch[] = [...this.tail, ...this.batches].map(({ c, n, ops }) => ({ c, n, ops }));
      // The number it will be sent with, so that sending it twice is harmless.
      if (this.queue.size) queue.push({ c: this.client, n: this.sequence + 1, ops: this.queue.list() });
      const key = this.storageKey + ":queue:" + this.client;
      if (queue.length) await storage.setItem(key, JSON.stringify(queue));
      else if (this.queueStored) await storage.removeItem(key);
      this.queueStored = queue.length > 0;
      if (this.queueStored && afterCopy) await afterCopy();
    }).catch(() => { /* Full or disabled. The document keeps working online. */ })
      .then(() => { if (this.dataChanged && !this.ended) this.writeSoon(); });
  }
}

// ---------------------------------------------------------------------------
// Recording changes
// ---------------------------------------------------------------------------

function toJson(value: unknown): DocValue | undefined {
  if (value === null || typeof value === "string" || typeof value === "boolean" || value === undefined) return value;
  if (typeof value === "number") {
    if (Number.isFinite(value)) return value;
    throw new AndromedusError("invalid", `${value} cannot be stored in a document.`);
  }
  const text = JSON.stringify(value) as string | undefined;
  if (text === undefined) throw new AndromedusError("invalid", `A ${typeof value} cannot be stored in a document.`);
  return JSON.parse(text) as DocValue;
}

/** Runs an edit against a draft and returns what it changed. */
export function recordChanges(data: DocObject, edit: (draft: DocObject) => unknown): DocOp[] {
  const ops: DocOp[] = [], owned = new WeakSet<object>();
  let working = data, done = false;
  // Lists are handed out as copies and compared afterwards.
  const lists = new Map<string, { path: string[]; before: string; list: DocValue[] }>();
  const drafts = new Map<string, DocObject>();

  const write = (op: DocOp) => {
    if (done) throw new AndromedusError("invalid", "A draft cannot be used after change() returns.");
    const prefix = JSON.stringify(op.p).slice(0, -1);
    for (const key of lists.keys()) if (key === prefix + "]" || key.startsWith(prefix + ",")) lists.delete(key);
    ops.push(op);
    working = applyDocOps(working, [op], owned);
  };
  const at = (path: string[]): DocObject | undefined => {
    let node: DocValue | undefined = working;
    for (const key of path) node = isDocObject(node) && Object.hasOwn(node, key) ? node[key] : undefined;
    return isDocObject(node) ? node : undefined;
  };
  const read = (path: string[], key: string): unknown => {
    const node = at(path);
    if (!node || !Object.hasOwn(node, key)) return undefined;
    const value = node[key], child = [...path, key];
    if (Array.isArray(value)) {
      const name = JSON.stringify(child);
      let entry = lists.get(name);
      if (!entry) {
        const before = JSON.stringify(value);
        lists.set(name, entry = { path: child, before, list: JSON.parse(before) as DocValue[] });
      }
      return entry.list;
    }
    return isDocObject(value) ? draft(child) : value;
  };
  const draft = (path: string[]): DocObject => {
    const name = JSON.stringify(path);
    let proxy = drafts.get(name);
    if (proxy) return proxy;
    proxy = new Proxy<DocObject>({}, {
      get: (_, key) => typeof key === "string" ? read(path, key) ?? (Object.hasOwn(at(path) ?? {}, key) ? null : Reflect.get(Object.prototype, key)) as DocValue : undefined,
      has: (_, key) => typeof key === "string" && Object.hasOwn(at(path) ?? {}, key),
      ownKeys: () => Object.keys(at(path) ?? {}),
      getOwnPropertyDescriptor: (_, key) => typeof key === "string" && Object.hasOwn(at(path) ?? {}, key)
        ? { configurable: true, enumerable: true, writable: true, value: read(path, key) } : undefined,
      set: (_, key, raw: unknown) => {
        if (typeof key !== "string") return false;
        const value = toJson(raw), node = at(path);
        // Replacing an object with an edited copy sends what was edited.
        const changes = diffDoc(node && Object.hasOwn(node, key) ? { [key]: node[key]! } : {}, value === undefined ? {} : { [key]: value });
        for (const op of changes) write(op.p.length ? { ...op, p: [...path, ...op.p] } : { p: [...path, key], v: value! });
        if (!changes.length) lists.delete(JSON.stringify([...path, key]));
        return true;
      },
      deleteProperty: (_, key) => {
        if (typeof key === "string" && Object.hasOwn(at(path) ?? {}, key)) write({ p: [...path, key] });
        return true;
      },
      defineProperty: () => false,
    });
    drafts.set(name, proxy);
    return proxy;
  };

  const result = edit(draft([]));
  if (result instanceof Promise) throw new AndromedusError("invalid", "change() needs a function that is not async.");
  for (const { path, before, list } of [...lists.values()]) {
    const value = toJson(list)!;
    if (JSON.stringify(value) !== before) write({ p: path, v: value });
  }
  done = true;
  return ops;
}

// ---------------------------------------------------------------------------

type Timer = ReturnType<typeof setTimeout>;
const unref = (timer: Timer) => { (timer as { unref?: () => void }).unref?.(); };

function randomId() {
  const bytes = globalThis.crypto.getRandomValues(new Uint8Array(12));
  return Array.from(bytes, byte => byte.toString(36).padStart(2, "0")).join("");
}

interface Locks {
  request<R>(name: string, options: { ifAvailable?: boolean }, run: (lock: unknown) => Promise<R> | R): Promise<R>;
}
/** Browsers release a lock when its page goes away, even after a crash. */
const locks = () => (globalThis as { navigator?: { locks?: Locks } }).navigator?.locks;

function holdLock(name: string): Promise<(() => void) | undefined> {
  const manager = locks();
  if (!manager) return Promise.resolve(undefined);
  return new Promise((resolve, reject) => {
    manager.request(name, {}, () => new Promise<void>(release => resolve(release))).catch(reject);
  });
}

/** Without locks there is only one page, as in React Native. */
async function withFreeLock(name: string, run: () => Promise<void>) {
  const manager = locks();
  if (!manager) return run();
  await manager.request(name, { ifAvailable: true }, lock => lock ? run() : undefined);
}
