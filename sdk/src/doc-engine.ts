// Live documents: the rules every copy of a document follows.
//
// This file is identical in the runtime and the SDK (a runtime test compares
// them) so the server, the local dev server and every client reach the same
// result from the same changes. It has no dependencies and does no I/O.

export type DocValue = null | boolean | number | string | DocValue[] | { [key: string]: DocValue };
export type DocObject = { [key: string]: DocValue };

/** `v` sets a field, `add` adds to a number, neither deletes the field. */
export interface DocOp {
  p: string[];
  v?: DocValue;
  add?: number;
}

export type DocBatch = [client: string, sequence: number, ops: DocOp[]];
export type DocMark = [client: string, sequence: number];

export type DocClientMessage = { t: "change"; c: string; n: number; ops: DocOp[] };
export type DocServerMessage =
  /** The whole document. `seen` is applied, `saved` is also durable. */
  | { t: "state"; v: number; ro?: true; seen: Record<string, number>; saved: Record<string, number>; data: DocObject }
  /** Everyone's changes, in the one order all copies apply them. */
  | { t: "changes"; b: DocBatch[] }
  /** Your changes were applied before anything that follows this message. */
  | { t: "ok"; b: DocMark[] }
  /** Your changes are on disk. */
  | { t: "saved"; b: DocMark[] }
  | { t: "reject"; c: string; n: number; error: string; message: string };

export const DOC_MAX_BYTES = 1024 * 1024;
/** Room for a whole document plus its envelope. */
export const DOC_MAX_MESSAGE_BYTES = DOC_MAX_BYTES + 256 * 1024;
export const DOC_MAX_OPS = 5000;
export const DOC_MAX_DEPTH = 32;
const MAX_KEY_LENGTH = 256;
const MAX_CLIENTS = 16;
/** Keep the most recent idle clients inline. Older receipts are indexed on disk. */
const MAX_IDLE_CLIENTS = 64;

/** WebSocket close codes a client treats differently from a lost connection. */
export const DOC_CLOSE = { invalid: 4400, unauthorized: 4401, forbidden: 4403, busy: 1013 } as const;

/** Space owned by signed-in users: `user/<their id>` needs no grant. */
export const DOC_USER_SPACE = "user";

const encoder = new TextEncoder();
export const docBytes = (text: string) => encoder.encode(text).byteLength;

export function isDocObject(value: unknown): value is DocObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

// ---------------------------------------------------------------------------
// Names and access
// ---------------------------------------------------------------------------

/** A document is `<space>/<name>`. Everything in a space is stored together. */
export function parseDocId(id: unknown): { id: string; space: string; name: string } {
  const slash = typeof id === "string" ? id.indexOf("/") : -1;
  if (typeof id === "string" && slash > 0 && id.length <= 400) {
    const space = id.slice(0, slash), name = id.slice(slash + 1);
    // eslint-disable-next-line no-control-regex
    if (/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/.test(space) && name && !/[\u0000-\u001f\u007f\ud800-\udfff]/.test(name))
      return { id, space, name };
  }
  throw new Error('A document id is "space/name", for example "world/lobby".');
}

export type DocAccess = "write" | "read" | null;

const strings = (value: unknown): string[] =>
  Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];

/**
 * Nothing is shared unless a token says so. A signed-in user always owns
 * `user/<id>`, even in an open project, and nobody else can be given it by
 * accident: only an exact `docs` grant reaches another user's document.
 */
export function docAccess(id: string, user: { id: string; claims?: Record<string, unknown> } | null, open = false): DocAccess {
  const { space } = parseDocId(id);
  if (user && id === DOC_USER_SPACE + "/" + user.id) return "write";
  const claims = user?.claims ?? {};
  if (strings(claims.docs).includes(id)) return "write";
  if (space !== DOC_USER_SPACE) {
    if (open) return "write";
    // A prefix has to name the whole space, so "world" cannot match "worlds/1".
    if (strings(claims.docPrefixes).some(prefix => prefix.includes("/") && id.startsWith(prefix))) return "write";
  }
  return strings(claims.docsRead).includes(id) ? "read" : null;
}

// ---------------------------------------------------------------------------
// Changes
// ---------------------------------------------------------------------------

function checkDepth(value: unknown, left: number): void {
  if (typeof value !== "object" || value === null) return;
  if (left <= 0) throw new Error(`Documents can nest at most ${DOC_MAX_DEPTH} levels.`);
  for (const child of Array.isArray(value) ? value : Object.values(value)) checkDepth(child, left - 1);
}

/** Checks changes from the network. Throws a message that is safe to return. */
export function parseDocOps(input: unknown): DocOp[] {
  if (!Array.isArray(input) || !input.length) throw new Error("Expected a list of changes.");
  if (input.length > DOC_MAX_OPS) throw new Error(`Send at most ${DOC_MAX_OPS} changes at once.`);
  return input.map((raw: unknown): DocOp => {
    if (!isDocObject(raw) || !Array.isArray(raw.p)) throw new Error("Every change needs a path.");
    const path = raw.p as unknown[];
    if (path.length > DOC_MAX_DEPTH) throw new Error(`Documents can nest at most ${DOC_MAX_DEPTH} levels.`);
    for (const key of path) {
      if (typeof key !== "string" || key.length > MAX_KEY_LENGTH || key === "__proto__")
        throw new Error(`Field names are strings of at most ${MAX_KEY_LENGTH} characters.`);
    }
    const p = path as string[];
    if (raw.add !== undefined) {
      if (!p.length || typeof raw.add !== "number" || !Number.isFinite(raw.add)) throw new Error("Only a number can be added to a field.");
      return { p, add: raw.add };
    }
    if (raw.v !== undefined) {
      if (!p.length && !isDocObject(raw.v)) throw new Error("A document is an object.");
      checkDepth(raw.v, DOC_MAX_DEPTH - p.length);
      return { p, v: raw.v };
    }
    if (!p.length) throw new Error("Set the document to {} to clear it.");
    return { p };
  });
}

const own = (node: DocObject, key: string): DocValue | undefined => Object.hasOwn(node, key) ? node[key] : undefined;

/**
 * Applies changes and returns the new document. Objects are copied before the
 * first write, so earlier results never change. A caller that keeps the result
 * to itself passes the same `owned` set each time to copy an object only once.
 *
 * A change whose parent is not an object does nothing, on every copy alike.
 */
export function applyDocOps(root: DocObject, ops: readonly DocOp[], owned: WeakSet<object> = new WeakSet()): DocObject {
  const writable = (node: DocObject): DocObject => {
    if (owned.has(node)) return node;
    const copy = { ...node };
    owned.add(copy);
    return copy;
  };
  for (const op of ops) {
    const last = op.p.length - 1;
    if (last < 0) {
      if (isDocObject(op.v)) root = op.v;
      continue;
    }
    // Look before writing: a change that does nothing must not create parents.
    let node: DocValue | undefined = root;
    for (let i = 0; i < last && node !== undefined; i++) node = isDocObject(node) ? own(node, op.p[i]!) : null;
    if (node !== undefined && !isDocObject(node)) continue;
    const key = op.p[last]!;
    const before = node === undefined ? undefined : own(node, key);
    let value = op.v;
    if (op.add !== undefined) {
      if (before !== undefined && typeof before !== "number") continue;
      value = (before ?? 0) + op.add;
      if (!Number.isFinite(value)) continue;
    } else if (value === undefined && before === undefined) continue;
    let parent = root = writable(root);
    for (let i = 0; i < last; i++) {
      const child = own(parent, op.p[i]!);
      parent = parent[op.p[i]!] = writable((child ?? {}) as DocObject);
    }
    if (value === undefined) delete parent[key];
    else parent[key] = value;
  }
  return root;
}

interface LogNode { last?: DocOp; order: number; ops: Set<DocOp>; kids: Map<string, LogNode> }
const logNode = (): LogNode => ({ order: 0, ops: new Set(), kids: new Map() });

/**
 * Changes waiting to be sent or stored, without the ones a later change makes
 * pointless. Applying the log to any document gives the same result as
 * applying every change that went in.
 */
export class DocLog {
  private root = logNode();
  private ops = new Set<DocOp>();
  private order = 0;

  get size() { return this.ops.size; }
  list(): DocOp[] { return [...this.ops]; }
  clear() { this.root = logNode(); this.ops.clear(); }

  push(ops: readonly DocOp[]) {
    for (const op of ops) {
      let node = this.root, above = 0, summed = false;
      for (const key of op.p) {
        above = Math.max(above, node.order);
        for (const parent of node.ops) summed ||= parent.add !== undefined;
        let next = node.kids.get(key);
        if (!next) node.kids.set(key, next = logNode());
        node = next;
      }
      const last = node.last;
      if (op.add !== undefined && last && !node.kids.size && node.order > above) {
        // Nothing touched this number in between, so one change is enough.
        const base = last.add ?? last.v;
        if (typeof base === "number" && Number.isFinite(base + op.add)) {
          if (last.add !== undefined) last.add = base + op.add;
          else last.v = base + op.add;
          continue;
        }
      }
      // Only a set can hide earlier changes. A delete does not create the
      // parents an earlier set would have, so dropping that set shows. Adding
      // to a parent also depends on whether an earlier set made it an object.
      if (op.v !== undefined && !summed) this.drop(node);
      const entry = { ...op };
      this.ops.add(entry);
      node.ops.add(entry);
      node.last = entry;
      node.order = ++this.order;
    }
  }

  private drop(node: LogNode) {
    for (const op of node.ops) this.ops.delete(op);
    node.ops.clear();
    for (const kid of node.kids.values()) this.drop(kid);
    node.kids.clear();
  }
}

/** The changes that turn one document into another. Lists count as one value. */
export function diffDoc(before: DocObject, after: DocObject): DocOp[] {
  const ops: DocOp[] = [];
  const walk = (a: DocObject, b: DocObject, path: string[]) => {
    for (const key of Object.keys(a)) if (!Object.hasOwn(b, key)) ops.push({ p: [...path, key] });
    for (const key of Object.keys(b)) {
      const from = own(a, key), to = b[key]!;
      if (from === to) continue;
      const p = [...path, key];
      if (isDocObject(from) && isDocObject(to)) walk(from, to, p);
      else if (typeof from !== "object" || typeof to !== "object" || JSON.stringify(from) !== JSON.stringify(to)) ops.push({ p, v: to });
    }
  };
  walk(before, after, []);
  return ops.length > DOC_MAX_OPS ? [{ p: [], v: after }] : ops;
}

// ---------------------------------------------------------------------------
// Server side
// ---------------------------------------------------------------------------

export interface DocPeer {
  doc: string;
  /** Scopes client ids, so one user cannot answer for another. */
  user: string;
  write: boolean;
  /** This connection's client id, then any whose unsent changes it took over. */
  clients: string[];
  /** Epoch milliseconds, or null for access that does not expire. */
  expiresAt: number | null;
  send(text: string): void;
  close(code: number, reason: string): void;
}

export type DocSeen = [key: string, sequence: number][];
export interface StoredDoc { data: DocObject; version: number; seen: DocSeen }
export interface DocSnapshot { json: string; bytes: number; version: number; seen: DocSeen }
/** One document's part of a commit. */
export interface DocWrite {
  id: string;
  version: number;
  bytes: number;
  /** Compact early on high churn instead of retaining a full ring of clients. */
  compact: boolean;
  ops(): DocOp[];
  /** Sequences that became part of the document in this commit. */
  seen(): DocSeen;
  snapshot(): DocSnapshot;
}

/** Synchronous, like the SQLite both servers use. */
export interface DocStore {
  load(id: string): StoredDoc | null;
  /** Stores without an index keep every receipt in the snapshot. */
  receipts?: {
    get(id: string, key: string): number | undefined;
    put(id: string, key: string, sequence: number): void;
  };
  /** All or nothing. `current` reads a document that is not in this commit. */
  commit(writes: DocWrite[], current: (id: string) => DocSnapshot): void;
  /** Nobody has this document open any more. */
  release(id: string, current: (id: string) => DocSnapshot): void;
  remove(id: string): void;
}

export interface DocEngineOptions {
  store: DocStore;
  now?: () => number;
  /** How long changes are gathered before one write, and before one broadcast. */
  commitMs?: number;
  broadcastMs?: number;
  /** Total size of documents held in memory. */
  maxLoadedBytes?: number;
  committed?: (docs: number) => void;
  /** Memory no longer matches the disk. Every connection has been closed. */
  failed?: (error: unknown) => void;
}

interface Doc {
  id: string;
  data: DocObject;
  owned: WeakSet<object>;
  version: number;
  /** Never lower than the real size, except for how numbers are written. */
  bytes: number;
  json?: string;
  seen: Map<string, number>;
  peers: Set<DocPeer>;
  stream: DocBatch[];
  dirty?: { log: DocLog; bytes: number; acks: Map<string, { c: string; n: number; before: number; peers: Set<DocPeer> }> };
}

const EARLY_COMMIT_BYTES = 512 * 1024;

export class DocEngine {
  private docs = new Map<string, Doc>();
  private commitTimer?: ReturnType<typeof setTimeout>;
  private commitAt = Infinity;
  private streamTimer?: ReturnType<typeof setTimeout>;
  private now: () => number;

  constructor(private options: DocEngineOptions) {
    this.now = options.now ?? Date.now;
  }

  /** True while memory holds something that is not on disk yet. */
  get busy() { return this.commitTimer !== undefined || this.streamTimer !== undefined; }

  // ---- documents ----------------------------------------------------------

  private load(id: string): Doc {
    let doc = this.docs.get(id);
    if (doc) return doc;
    const stored = this.options.store.load(id);
    doc = { id, data: stored?.data ?? {}, owned: new WeakSet(), version: stored?.version ?? 0, bytes: 0,
      seen: new Map(stored?.seen), peers: new Set(), stream: [] };
    this.measure(doc);
    this.docs.set(id, doc);
    return doc;
  }

  private json(doc: Doc) { return doc.json ??= JSON.stringify(doc.data); }
  private measure(doc: Doc) { return doc.bytes = docBytes(this.json(doc)); }

  private snapshot = (id: string): DocSnapshot => {
    const doc = this.load(id);
    const bytes = this.measure(doc);
    const receipts = this.options.store.receipts;
    // Only spill committed marks. Local storage can then persist these before
    // the snapshot even without a transaction. Never drop a lost-ack retry.
    if (receipts && doc.seen.size > MAX_IDLE_CLIENTS) {
      const live = new Set<string>();
      for (const peer of doc.peers) for (const c of peer.clients) live.add(seenKey(peer, c));
      let idle = [...doc.seen.keys()].filter(key => !live.has(key)).length;
      for (const key of doc.seen.keys()) {
        if (idle <= MAX_IDLE_CLIENTS) break;
        if (live.has(key) || doc.dirty?.acks.has(key)) continue;
        receipts.put(id, key, doc.seen.get(key)!);
        doc.seen.delete(key);
        idle--;
      }
    }
    return { json: this.json(doc), bytes, version: doc.version, seen: [...doc.seen] };
  };

  private sequence(doc: Doc, key: string) {
    // A spill always leaves at least MAX_IDLE_CLIENTS inline.
    return doc.seen.get(key) ?? (doc.seen.size >= MAX_IDLE_CLIENTS ? this.options.store.receipts?.get(doc.id, key) : undefined);
  }

  private evict(doc: Doc) {
    if (doc.peers.size || doc.dirty || this.docs.get(doc.id) !== doc) return;
    this.options.store.release(doc.id, this.snapshot);
    this.docs.delete(doc.id);
  }

  read(id: string): { data: DocObject; version: number } {
    const doc = this.load(id);
    // A later change copies nothing it already owns, so hand out a fresh copy.
    const result = { data: JSON.parse(this.json(doc)) as DocObject, version: doc.version };
    this.evict(doc);
    return result;
  }

  /** Newer versions than the stored ones, for listings. */
  loaded(id: string) {
    const doc = this.docs.get(id);
    return doc && { version: doc.version, bytes: doc.bytes };
  }

  // ---- connections --------------------------------------------------------

  /** Adds a connection. `resume` skips the document for one that already has it. */
  open(peer: DocPeer, resume = false) {
    const loaded = [...this.docs.values()].reduce((sum, doc) => sum + doc.bytes, 0);
    if (!resume && loaded > (this.options.maxLoadedBytes ?? Infinity) && !this.docs.has(peer.doc))
      return peer.close(DOC_CLOSE.busy, "Too many documents are open in this space.");
    peer.clients = peer.clients.slice(0, MAX_CLIENTS);
    const doc = this.load(peer.doc);
    if (resume) return void doc.peers.add(peer);
    this.settleOrder(doc);
    doc.peers.add(peer);
    const seen: Record<string, number> = {}, saved: Record<string, number> = {};
    for (const c of peer.clients) {
      const key = seenKey(peer, c), n = this.sequence(doc, key);
      if (n === undefined) continue;
      const ack = doc.dirty?.acks.get(key);
      seen[c] = n;
      saved[c] = ack ? ack.before : n;
      ack?.peers.add(peer);
    }
    const head = JSON.stringify({ t: "state", v: doc.version, ...(!peer.write && { ro: true }), seen, saved });
    this.deliver(peer, head.slice(0, -1) + ',"data":' + this.json(doc) + "}");
  }

  /**
   * A client that is alone is not told the order of changes, because its own
   * is the only one. Tell it before anyone else's change can arrive.
   */
  private settleOrder(doc: Doc) {
    this.broadcast(doc);
    if (doc.peers.size !== 1 || !doc.dirty) return;
    const [only] = doc.peers;
    const b = [...doc.dirty.acks.values()].filter(ack => ack.peers.has(only!)).map((ack): DocMark => [ack.c, ack.n]);
    if (b.length) this.send(only!, { t: "ok", b });
  }

  close(peer: DocPeer) {
    const doc = this.load(peer.doc);
    if (!doc.peers.has(peer)) return this.evict(doc);
    this.broadcast(doc);
    doc.peers.delete(peer);
    if (doc.peers.size) return;
    if (doc.dirty) this.commit();
    this.evict(doc);
  }

  receive(peer: DocPeer, text: string) {
    let message: DocClientMessage, ops: DocOp[];
    try {
      message = JSON.parse(text) as DocClientMessage;
      if (message?.t !== "change" || typeof message.c !== "string" || !/^[\w-]{1,40}$/.test(message.c) ||
          !Number.isSafeInteger(message.n) || message.n < 1) throw new Error();
    } catch {
      return peer.close(DOC_CLOSE.invalid, "Unexpected message.");
    }
    if (this.expired(peer)) return;
    const { c, n } = message;
    const reject = (error: string, reason: string) => this.send(peer, { t: "reject", c, n, error, message: reason });
    if (!peer.clients.includes(c)) {
      if (peer.clients.length >= MAX_CLIENTS) return peer.close(DOC_CLOSE.invalid, "Too many client ids.");
      peer.clients.push(c);
    }
    if (!peer.write) return reject("forbidden", "This connection can only read the document.");
    const doc = this.load(peer.doc);
    const key = seenKey(peer, c);
    const before = this.sequence(doc, key) ?? 0;
    if (n <= before) {
      // Already applied. Say it is saved now, or when it is.
      const ack = doc.dirty?.acks.get(key);
      if (ack) ack.peers.add(peer);
      else this.send(peer, { t: "saved", b: [[c, n]] });
      return;
    }
    try { ops = parseDocOps(message.ops); }
    catch (error) { return reject("invalid", (error as Error).message); }
    if (!this.apply(doc, ops, docBytes(text))) return reject("payload_too_large", TOO_LARGE);
    // Most recently used last.
    doc.seen.delete(key);
    doc.seen.set(key, n);
    const acks = doc.dirty!.acks, ack = acks.get(key);
    if (ack) { ack.n = n; ack.peers.add(peer); }
    else acks.set(key, { c, n, before, peers: new Set([peer]) });
    this.queue(doc, [c, n, ops]);
  }

  // ---- server changes -----------------------------------------------------

  /** Applies a change from trusted code. Durable after the next commit. */
  change(id: string, ops: DocOp[], commitWithin = 50) {
    const doc = this.load(id);
    if (!this.apply(doc, ops, docBytes(JSON.stringify(ops)))) {
      this.evict(doc);
      throw new RangeError(TOO_LARGE);
    }
    this.settleOrder(doc);
    this.queue(doc, ["", 0, ops], commitWithin);
    return doc.version;
  }

  /** Deletes the document and everything stored about it. */
  remove(id: string) {
    const doc = this.load(id);
    this.broadcast(doc);
    const marks = doc.dirty?.acks.values() ?? [];
    this.options.store.remove(id);
    // Changes made before the deletion are settled: they are gone.
    for (const { c, n, peers } of marks) for (const peer of peers) this.send(peer, { t: "saved", b: [[c, n]] });
    doc.data = {};
    doc.json = doc.dirty = undefined;
    doc.version = 0;
    this.measure(doc);
    for (const peer of doc.peers) {
      const seen: Record<string, number> = {};
      for (const c of peer.clients) seen[c] = doc.seen.get(seenKey(peer, c)) ?? 0;
      this.send(peer, { t: "state", v: 0, ...(!peer.write && { ro: true as const }), seen, saved: seen, data: {} });
    }
    doc.seen.clear();
    this.evict(doc);
  }

  // ---- internals ----------------------------------------------------------

  private apply(doc: Doc, ops: DocOp[], bytes: number): boolean {
    // The message is at least as long as what it adds, apart from the braces
    // of missing parents and the digits of a sum. Measure only near the limit.
    let grows = bytes;
    for (const op of ops) grows += 3 * op.p.length + (op.add === undefined ? 0 : 24);
    if (doc.bytes + grows > DOC_MAX_BYTES) this.measure(doc);
    if (doc.bytes + grows > DOC_MAX_BYTES) {
      const data = applyDocOps(doc.data, ops);
      const json = JSON.stringify(data), size = docBytes(json);
      if (size > DOC_MAX_BYTES) return false;
      Object.assign(doc, { data, json, bytes: size, owned: new WeakSet() });
    } else {
      doc.data = applyDocOps(doc.data, ops, doc.owned);
      doc.json = undefined;
      doc.bytes += grows;
    }
    doc.version++;
    doc.dirty ??= { log: new DocLog(), bytes: 0, acks: new Map() };
    doc.dirty.log.push(ops);
    doc.dirty.bytes += bytes;
    return true;
  }

  private queue(doc: Doc, batch: DocBatch, within = this.options.commitMs ?? 1000) {
    // Alone, a client already knows the order: its own.
    if (doc.peers.size > 1 || (doc.peers.size && !batch[0])) {
      doc.stream.push(batch);
      this.streamTimer ??= setTimeout(() => this.flush(), this.options.broadcastMs ?? 50);
    }
    if (doc.dirty!.bytes > EARLY_COMMIT_BYTES) return this.commit();
    const at = this.now() + within;
    if (at >= this.commitAt) return;
    clearTimeout(this.commitTimer);
    this.commitAt = at;
    this.commitTimer = setTimeout(() => this.commit(), within);
  }

  private broadcast(doc: Doc) {
    if (!doc.stream.length) return;
    const text = JSON.stringify({ t: "changes", b: doc.stream } satisfies DocServerMessage);
    doc.stream = [];
    for (const peer of doc.peers) if (!this.expired(peer)) this.deliver(peer, text);
  }

  flush() {
    clearTimeout(this.streamTimer);
    this.streamTimer = undefined;
    for (const doc of this.docs.values()) this.broadcast(doc);
  }

  commit() {
    clearTimeout(this.commitTimer);
    this.commitTimer = undefined;
    this.commitAt = Infinity;
    // Everyone learns the order of a change before hearing that it is saved.
    this.flush();
    const dirty = [...this.docs.values()].filter(doc => doc.dirty);
    if (!dirty.length) return this.options.committed?.(0);
    try {
      this.options.store.commit(dirty.map((doc): DocWrite => ({
        id: doc.id, version: doc.version, bytes: doc.dirty!.bytes,
        compact: doc.seen.size > 2 * MAX_IDLE_CLIENTS + doc.peers.size * MAX_CLIENTS,
        ops: () => doc.dirty!.log.list(),
        seen: () => [...doc.dirty!.acks].map(([key, ack]) => [key, ack.n]),
        snapshot: () => this.snapshot(doc.id),
      })), this.snapshot);
    } catch (error) {
      // Clients still hold everything unsaved. Start again from the disk.
      this.reset(1011, "Could not save. Reconnecting.");
      this.options.failed?.(error);
      return;
    }
    const saved = new Map<DocPeer, DocMark[]>();
    for (const doc of dirty) {
      for (const { c, n, peers } of doc.dirty!.acks.values()) for (const peer of peers) {
        if (!doc.peers.has(peer)) continue;
        const marks = saved.get(peer);
        if (marks) marks.push([c, n]);
        else saved.set(peer, [[c, n]]);
      }
      doc.dirty = undefined;
    }
    for (const [peer, b] of saved) this.send(peer, { t: "saved", b });
    for (const doc of [...this.docs.values()]) this.evict(doc);
    this.options.committed?.(dirty.length);
  }

  /** Closes every connection and forgets everything that is only in memory. */
  reset(code: number, reason: string) {
    clearTimeout(this.commitTimer);
    clearTimeout(this.streamTimer);
    this.commitTimer = this.streamTimer = undefined;
    this.commitAt = Infinity;
    const peers = [...this.docs.values()].flatMap(doc => [...doc.peers]);
    this.docs.clear();
    for (const peer of peers) peer.close(code, reason);
    return peers.length;
  }

  private expired(peer: DocPeer) {
    if (peer.expiresAt === null || peer.expiresAt > this.now()) return false;
    peer.close(DOC_CLOSE.unauthorized, "Token expired.");
    return true;
  }

  private send(peer: DocPeer, message: DocServerMessage) { this.deliver(peer, JSON.stringify(message)); }
  private deliver(peer: DocPeer, text: string) {
    try { peer.send(text); } catch { /* It is closing. The client resends what was not saved. */ }
  }
}

const TOO_LARGE = `A document can be at most ${DOC_MAX_BYTES / 1024 / 1024} MiB.`;
const seenKey = (peer: DocPeer, client: string) => client + ":" + peer.user;
