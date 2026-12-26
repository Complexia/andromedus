import type { AsyncOfflineStorage } from "./offline-storage.js";
import { onlineManager } from "@tanstack/react-query";
import { buildLiveHttpEndpoint, type AndromedusClient } from "./client.js";
import { getFunctionPath, type FunctionReference } from "./functions.js";
import { AndromedusError } from "./types.js";

/** Explicitly opt into local storage of JSON query results. Use a separate scope per tenant and user. */
export interface QueryPersistence {
  scope: string;
  storage: AsyncOfflineStorage | Pick<Storage, "getItem" | "setItem" | "removeItem">;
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
    async load() {
      try {
        const raw = await storage.getItem(key);
        if (!raw) return undefined;
        const { savedAt, value } = JSON.parse(raw);
        const age = Date.now() - savedAt;
        if (Number.isSafeInteger(savedAt) && age >= 0 && age < maxAgeMs) return value;
        // Never delete a newer response written while the read was in flight.
      } catch { /* Storage may be disabled or the cache corrupted. */ }
      return undefined;
    },
    async save(value: unknown) {
      try {
        await storage.setItem(key, JSON.stringify({ savedAt: Date.now(), value }));
      } catch { /* A storage quota must never fail the network request. */ }
    },
    async clear() {
      try { await storage.removeItem(key); } catch { /* Best effort. */ }
    },
  };
}

interface PendingWrites {
  tail: Promise<void>;
  saving: Promise<void>;
  count: number;
}
const queues = new WeakMap<AndromedusClient, Map<string, PendingWrites>>();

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

/** Explicitly persist JSON mutation arguments. Requires authenticated mutations and idempotency receipts. */
export interface MutationPersistence {
  storage: AsyncOfflineStorage | Pick<Storage, "key" | "length" | "getItem" | "setItem" | "removeItem">;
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
  const local = ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  if (!(url.protocol === "https:" || (local && url.protocol === "http:")) ||
      !userId.trim() || !Number.isSafeInteger(maxAgeMs) || maxAgeMs < 1 || maxAgeMs > 82_800_000) {
    throw new AndromedusError("invalid", "Persisted writes require HTTPS or loopback, userId and lifetime of at most 23 hours.");
  }
  // Separate keys prevent lost appends across tabs. The hosted receipt resolves racing deliveries.
  const prefix = "andromedus:mutations:v1:" + JSON.stringify([
    url.origin, url.pathname, client.project, client.hub, client.shardKey, userId, scope, path,
  ]) + ":";
  const keys = async () => {
    if ("getAllKeys" in storage) {
      return (await storage.getAllKeys()).filter(k => k.startsWith(prefix)).map(k => k.slice(prefix.length));
    }
    const matches: string[] = [];
    for (let i = 0; i < storage.length; i++) {
      const key = storage.key(i);
      if (key?.startsWith(prefix)) matches.push(key.slice(prefix.length));
    }
    return matches;
  };
  return {
    keys,
    async save(key: string, args: unknown) {
      if ((await keys()).length >= 100) throw new AndromedusError("limit_exceeded", "Persisted mutation queue is full.");
      const savedAt = Date.now();
      const write = { key, savedAt, order: ++writeOrder, expiresAt: savedAt + maxAgeMs, args };
      const raw = JSON.stringify(write);
      if (new TextEncoder().encode(raw).length > 262144) throw new AndromedusError("payload_too_large", "Persisted mutation exceeds 256 KiB.");
      await storage.setItem(prefix + key, raw);
      return write;
    },
    async load(key: string): Promise<StoredWrite | null> {
      const raw = await storage.getItem(prefix + key);
      if (!raw) return null;
      try {
        const w = JSON.parse(raw);
        if (w.key !== key || !/^[0-9a-f-]{36}$/.test(key) || !Number.isSafeInteger(w.order) || !Number.isSafeInteger(w.savedAt) ||
            !Number.isSafeInteger(w.expiresAt) || w.savedAt > Date.now() || !("args" in w)) throw new Error();
        w.expiresAt = Math.min(w.expiresAt, w.savedAt + maxAgeMs);
        if (w.expiresAt > Date.now()) return w;
      } catch {
        await storage.removeItem(prefix + key);
        throw new AndromedusError("invalid", "Discarded a corrupt queued mutation.");
      }
      await storage.removeItem(prefix + key);
      throw new AndromedusError("timeout", "Queued mutation expired before delivery.");
    },
    async remove(key: string) { await storage.removeItem(prefix + key); },
  };
}

function storageError(err: unknown) {
  return err instanceof AndromedusError ? err : new AndromedusError("unavailable", "Could not access persisted mutations.");
}

export async function recoverMutations<Args, Result>(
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
    for (const key of await store.keys()) {
      if (active.get(client)?.has(scope + ":" + key)) continue;
      try {
        const write = await store.load(key);
        if (write) pending.push(write);
      } catch (err) { report(err, key); }
    }
    pending.sort((a, b) => a.savedAt - b.savedAt || a.order - b.order);
    for (const write of pending) {
      if (client.getCacheScope() !== scope || active.get(client)?.has(scope + ":" + write.key)) continue;
      void enqueueMutation(client, scope, ref, write.args as Args, config, write)
        .catch(err => report(err, write.key));
    }
  } catch (err) { report(err); }
}

/** FIFO per session, user and scope. Retry only with an idempotency receipt. */
export async function enqueueMutation<Args, Result>(
  client: AndromedusClient,
  scope: number,
  ref: FunctionReference<"mutation", "public", Args, Result>,
  args: Args,
  config?: MutationPersistence,
  restored?: StoredWrite,
): Promise<Result> {
  const snapshot = JSON.parse(JSON.stringify(args ?? {}));
  const key = restored?.key ?? globalThis.crypto?.randomUUID?.();
  const store = config && journal(client, getFunctionPath(ref), config);
  const userId = config?.userId;
  const marker = scope + ":" + key;
  const partition = JSON.stringify([scope, userId, config?.scope]);
  let partitions = queues.get(client);
  if (!partitions) queues.set(client, partitions = new Map());
  const queue = partitions.get(partition) ?? { count: 0, tail: Promise.resolve(), saving: Promise.resolve() };
  if (queue.count >= 100) throw new AndromedusError("limit_exceeded", "Offline mutation queue is full.");
  let saved: Promise<unknown> | undefined;
  if (store && userId) {
    if (!key) throw new AndromedusError("unavailable", "Persisted mutations require secure random IDs.");
    if (!restored) {
      if (!client.hasTokenSubject(userId)) throw new AndromedusError("unauthorized", "Sign in before persisting mutations.");
      // Serialize storage separately from dispatch. A slow adapter must not
      // reorder saved writes or let concurrent appends race the size check.
      saved = queue.saving.then(() => store.save(key, snapshot));
      queue.saving = saved.then(() => {}, () => {});
    }
    if (!active.has(client)) active.set(client, new Set());
    active.get(client)!.add(marker);
  }
  partitions.set(partition, queue);
  const previous = queue.tail;
  let release!: () => void;
  queue.tail = new Promise(resolve => { release = resolve; });
  queue.count++;
  try {
    // Persist immediately even if an earlier write is waiting for connectivity.
    try { await saved; } catch (err) { await previous; throw storageError(err); }
    await previous;
    for (let attempt = 0; ; attempt++) {
      while (client.getCacheScope() === scope && !onlineManager.isOnline()) await waitUntilOnline(client, scope);
      if (scope !== client.getCacheScope()) throw new AndromedusError("unauthorized", "Queued mutation belongs to a different session.");
      if (!store || !userId || !key) return await client.queuedMutation(ref, snapshot, scope, key);
      const write = await store.load(key);
      if (!write || JSON.stringify(write.args) !== JSON.stringify(snapshot)) {
        throw new AndromedusError("conflict", "Queued mutation was removed or changed in another tab.");
      }
      let result: Result;
      try {
        result = await client.queuedMutation(ref, snapshot, scope, key, { userId, expiresAt: write.expiresAt });
      } catch (err) {
        const transient = err instanceof AndromedusError &&
          (err.status === 0 || err.status === 408 || err.status === 429 || err.status >= 500);
        if (transient && attempt < 2 && client.getCacheScope() === scope) {
          await new Promise(resolve => setTimeout(resolve, 500 * 2 ** attempt));
          continue;
        }
        // Keep uncertain deliveries and authentication failures for a later matching session.
        if (err instanceof AndromedusError && !transient && err.status !== 401 && err.status !== 429) await store.remove(key);
        throw err;
      }
      // The commit succeeded. A storage failure must not trigger an optimistic rollback.
      try { await store.remove(key); } catch (err) { config?.onReplayError(storageError(err), key); }
      return result;
    }
  } finally {
    active.get(client)?.delete(marker);
    if (--queue.count === 0) partitions.delete(partition);
    release();
  }
}
