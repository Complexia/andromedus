import { onlineManager } from "@tanstack/react-query";
import { buildLiveHttpEndpoint, type AndromedusClient } from "./client.js";
import { getFunctionPath, type FunctionReference } from "./functions.js";
import { AndromedusError } from "./types.js";

/** Explicitly opt into local storage of JSON query results. Use a separate scope per tenant and user. */
export interface QueryPersistence {
  scope: string;
  storage: Pick<Storage, "getItem" | "setItem" | "removeItem">;
  /** Maximum time to show a cached response offline (default 24 hours). */
  maxAgeMs?: number;
}

export function queryPersistence(
  client: AndromedusClient,
  config: QueryPersistence | undefined,
  path: string,
  argsKey: string,
) {
  if (!config?.scope.trim()) return undefined;
  const { storage, scope, maxAgeMs = 86_400_000 } = config;
  // Never store connection credentials or query parameters from the server URL.
  const url = new URL(buildLiveHttpEndpoint(client.url, client.project, ""));
  const key = "andromedus:offline:v1:" + JSON.stringify([
    url.origin, url.pathname, client.project, client.hub, client.shardKey, scope, path, argsKey,
  ]);
  return {
    load() {
      try {
        const raw = storage.getItem(key);
        if (!raw) return undefined;
        const { savedAt, value } = JSON.parse(raw);
        const age = Date.now() - savedAt;
        if (Number.isSafeInteger(savedAt) && age >= 0 && age < maxAgeMs) return value;
        storage.removeItem(key);
      } catch { /* Storage may be disabled or the cache corrupted. */ }
      return undefined;
    },
    save(value: unknown) {
      try {
        storage.setItem(key, JSON.stringify({ savedAt: Date.now(), value }));
      } catch { /* A storage quota must never fail the network request. */ }
    },
    clear() {
      try { storage.removeItem(key); } catch { /* Best effort. */ }
    },
  };
}

interface PendingWrites {
  tail: Promise<void>;
  count: number;
}
const queues = new WeakMap<AndromedusClient, PendingWrites>();

function waitUntilOnline(client: AndromedusClient, scope: number): Promise<void> {
  if (onlineManager.isOnline()) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const finish = () => {
      unsubscribe();
      unwatch();
      if (client.getCacheScope() === scope) resolve();
      else reject(new AndromedusError("unauthorized", "Session changed before a queued mutation could be sent."));
    };
    const unsubscribe = onlineManager.subscribe(online => { if (online) finish(); });
    const unwatch = client.onCacheScope(finish);
  });
}

/** Explicitly persist JSON mutation arguments. Hosted, authenticated mutations only. */
export interface MutationPersistence {
  storage: Pick<Storage, "key" | "length" | "getItem" | "setItem" | "removeItem">;
  /** Must equal the authenticated JWT subject, never an access token. */
  userId: string;
  /** Optional tenant or application version boundary. */
  scope?: string;
  /** Defaults to 12 hours. Capped below the hosted 24-hour receipt window. */
  maxAgeMs?: number;
  /** Receives recovered failures, including conflicts, expiration and storage errors. */
  onReplayError: (error: AndromedusError, idempotencyKey?: string) => void;
}

let writeOrder = 0;
type StoredWrite = { key: string; savedAt: number; order: number; expiresAt: number; args: unknown };
const active = new WeakMap<AndromedusClient, Set<string>>();

function journal(client: AndromedusClient, path: string, config: MutationPersistence) {
  const { storage, userId, scope, maxAgeMs = 43_200_000 } = config;
  const url = new URL(buildLiveHttpEndpoint(client.url, client.project, ""));
  if (url.protocol !== "https:" || !/^(?:[a-z0-9-]+\.)?api\.andromedus\.dev$/.test(url.host) ||
      !userId.trim() || !Number.isSafeInteger(maxAgeMs) || maxAgeMs < 1 || maxAgeMs > 82_800_000) {
    throw new AndromedusError("invalid", "Persisted writes require a hosted project, userId and lifetime of at most 23 hours.");
  }
  // Separate keys prevent lost appends across tabs. The hosted receipt resolves racing deliveries.
  const prefix = "andromedus:mutations:v1:" + JSON.stringify([
    url.origin, url.pathname, client.project, client.hub, client.shardKey, userId, scope, path,
  ]) + ":";
  const keys = () => {
    const matches: string[] = [];
    for (let i = 0; i < storage.length; i++) {
      const key = storage.key(i);
      if (key?.startsWith(prefix)) matches.push(key.slice(prefix.length));
    }
    return matches;
  };
  return {
    keys,
    save(key: string, args: unknown) {
      if (keys().length >= 100) throw new AndromedusError("limit_exceeded", "Persisted mutation queue is full.");
      const savedAt = Date.now();
      const write = { key, savedAt, order: ++writeOrder, expiresAt: savedAt + maxAgeMs, args };
      const raw = JSON.stringify(write);
      if (new TextEncoder().encode(raw).length > 262144) throw new AndromedusError("payload_too_large", "Persisted mutation exceeds 256 KiB.");
      storage.setItem(prefix + key, raw);
      return write;
    },
    load(key: string): StoredWrite | null {
      const raw = storage.getItem(prefix + key);
      if (!raw) return null;
      try {
        const w = JSON.parse(raw);
        if (w.key !== key || !/^[0-9a-f-]{36}$/.test(key) || !Number.isSafeInteger(w.order) || !Number.isSafeInteger(w.savedAt) ||
            !Number.isSafeInteger(w.expiresAt) || w.savedAt > Date.now() || !("args" in w)) throw new Error();
        w.expiresAt = Math.min(w.expiresAt, w.savedAt + maxAgeMs);
        if (w.expiresAt > Date.now()) return w;
      } catch {
        storage.removeItem(prefix + key);
        throw new AndromedusError("invalid", "Discarded a corrupt queued mutation.");
      }
      storage.removeItem(prefix + key);
      throw new AndromedusError("timeout", "Queued mutation expired before delivery.");
    },
    remove(key: string) { storage.removeItem(prefix + key); },
  };
}

function storageError(err: unknown) {
  return err instanceof AndromedusError ? err : new AndromedusError("unavailable", "Could not access persisted mutations.");
}

export function recoverMutations<Args, Result>(
  client: AndromedusClient,
  scope: number,
  ref: FunctionReference<"mutation", "public", Args, Result>,
  config: MutationPersistence,
) {
  if (scope !== client.getCacheScope() || !onlineManager.isOnline()) return;
  const report = (error: unknown, key?: string) => {
    if (scope === client.getCacheScope()) config.onReplayError(storageError(error), key);
  };
  try {
    const store = journal(client, getFunctionPath(ref), config);
    const pending: StoredWrite[] = [];
    for (const key of store.keys()) {
      if (active.get(client)?.has(scope + ":" + key)) continue;
      try {
        const write = store.load(key);
        if (write) pending.push(write);
      } catch (err) { report(err, key); }
    }
    pending.sort((a, b) => a.savedAt - b.savedAt || a.order - b.order);
    for (const write of pending) {
      void enqueueMutation(client, scope, ref, write.args as Args, config, write)
        .catch(err => report(err, write.key));
    }
  } catch (err) { report(err); }
}

/** Client FIFO. Only durable writes to the hosted idempotent endpoint are retried. */
export async function enqueueMutation<Args, Result>(
  client: AndromedusClient,
  scope: number,
  ref: FunctionReference<"mutation", "public", Args, Result>,
  args: Args,
  config?: MutationPersistence,
  restored?: StoredWrite,
): Promise<Result> {
  let queue = queues.get(client);
  if (!queue) {
    queue = { count: 0, tail: Promise.resolve() };
    queues.set(client, queue);
  }
  if (queue.count >= 100) throw new AndromedusError("limit_exceeded", "Offline mutation queue is full.");
  const snapshot = JSON.parse(JSON.stringify(args ?? {}));
  const key = restored?.key ?? globalThis.crypto?.randomUUID?.();
  const store = config && journal(client, getFunctionPath(ref), config);
  const userId = config?.userId;
  const marker = scope + ":" + key;
  if (store && userId) {
    if (!key) throw new AndromedusError("unavailable", "Persisted mutations require secure random IDs.");
    if (!restored) {
      if (!client.hasTokenSubject(userId)) throw new AndromedusError("unauthorized", "Sign in before persisting mutations.");
      try { store.save(key, snapshot); } catch (err) { throw storageError(err); }
    }
    if (!active.has(client)) active.set(client, new Set());
    active.get(client)!.add(marker);
  }
  const previous = queue.tail;
  let release!: () => void;
  queue.tail = new Promise(resolve => { release = resolve; });
  queue.count++;
  try {
    await previous;
    for (let attempt = 0; ; attempt++) {
      while (client.getCacheScope() === scope && !onlineManager.isOnline()) await waitUntilOnline(client, scope);
      if (scope !== client.getCacheScope()) throw new AndromedusError("unauthorized", "Queued mutation belongs to a different session.");
      if (!store || !userId || !key) return await client.queuedMutation(ref, snapshot, scope, key);
      const write = store.load(key);
      if (!write || JSON.stringify(write.args) !== JSON.stringify(snapshot)) {
        throw new AndromedusError("conflict", "Queued mutation was removed or changed in another tab.");
      }
      let result: Result;
      try {
        result = await client.queuedMutation(ref, snapshot, scope, key, { userId, expiresAt: write.expiresAt });
      } catch (err) {
        const transient = err instanceof AndromedusError &&
          (err.status === 0 || err.status === 408 || err.status >= 500);
        if (transient && attempt < 2 && client.getCacheScope() === scope) {
          await new Promise(resolve => setTimeout(resolve, 500 * 2 ** attempt));
          continue;
        }
        // Keep uncertain deliveries and authentication failures for a later matching session.
        if (err instanceof AndromedusError && !transient && err.status !== 401 && err.status !== 429) store.remove(key);
        throw err;
      }
      // The commit succeeded. A storage failure must not trigger an optimistic rollback.
      try { store.remove(key); } catch (err) { config?.onReplayError(storageError(err), key); }
      return result;
    }
  } finally {
    active.get(client)?.delete(marker);
    queue.count--;
    release();
  }
}
