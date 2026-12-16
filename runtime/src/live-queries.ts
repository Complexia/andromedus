import { matchesReadDependency, type ReadDependency, type RowChange } from "./reactivity";
import type { LiveSocketHandle } from "./hub-core";
import type { LiveUser } from "./types";

export interface SocketQuerySubRecord {
  subId: string;
  path: string;
  args: Record<string, unknown>;
}

interface SubscriberEntry {
  connId: string;
  subId: string;
  ws: LiveSocketHandle;
}

export interface LiveQueryGroup {
  key: string;
  release: string;
  path: string;
  args: Record<string, unknown>;
  user: LiveUser | null;
  dependencies: ReadDependency[];
  indexedKeys: string[];
  version: number;
  subscribers: Map<string, SubscriberEntry>; // key: connId + "\0" + subId
}

/**
 * Server-managed reactive query fanout registry.
 * Groups sockets sharing identical (release, path, canonicalArgs, principal) so
 * a matching commit evaluates each affected query ONCE and pushes a pre-serialized
 * JSON frame directly over WebSocket to every authorized subscriber in O(N).
 */
export class LiveQueryRegistry {
  private readonly groups = new Map<string, LiveQueryGroup>();
  private readonly eqIndex = new Map<string, Set<string>>();
  private readonly tableWide = new Map<string, Set<string>>();
  private readonly byConn = new Map<string, Map<string, string>>(); // connId -> subId -> groupKey
  private hydrated = false;

  get activeGroupCount(): number {
    return this.groups.size;
  }

  get isHydrated(): boolean {
    return this.hydrated;
  }

  markHydrated(): void {
    this.hydrated = true;
  }

  clear(): void {
    this.groups.clear();
    this.eqIndex.clear();
    this.tableWide.clear();
    this.byConn.clear();
    this.hydrated = false;
  }

  static groupKey(release: string, path: string, serializedArgs: string, user: LiveUser | null): string {
    return `${release}\0${path}\0${serializedArgs}\0${user ? JSON.stringify(user) : ""}`;
  }

  private indexGroup(group: LiveQueryGroup): void {
    this.unindexGroup(group);
    if (group.dependencies.length === 0) return;
    for (let i = 0; i < group.dependencies.length; i++) {
      const dep = group.dependencies[i]!;
      if (dep.kind === "point") {
        const idxKey = `${dep.table}\0_id\0${dep.id}`;
        let set = this.eqIndex.get(idxKey);
        if (!set) this.eqIndex.set(idxKey, (set = new Set()));
        set.add(group.key);
        group.indexedKeys.push("E:" + idxKey);
      } else if (dep.kind === "scan") {
        const eqClause = dep.clauses?.find(
          (c) =>
            c.op === "eq" &&
            (typeof c.value === "string" || typeof c.value === "number" || typeof c.value === "boolean"),
        );
        if (eqClause) {
          const idxKey = `${dep.table}\0${eqClause.field}\0${String(eqClause.value)}`;
          let set = this.eqIndex.get(idxKey);
          if (!set) this.eqIndex.set(idxKey, (set = new Set()));
          set.add(group.key);
          group.indexedKeys.push("E:" + idxKey);
        } else {
          let set = this.tableWide.get(dep.table);
          if (!set) this.tableWide.set(dep.table, (set = new Set()));
          set.add(group.key);
          group.indexedKeys.push("T:" + dep.table);
        }
      } else if (dep.kind === "raw") {
        for (let j = 0; j < dep.tables.length; j++) {
          const t = dep.tables[j]!;
          let set = this.tableWide.get(t);
          if (!set) this.tableWide.set(t, (set = new Set()));
          set.add(group.key);
          group.indexedKeys.push("T:" + t);
        }
      }
    }
  }

  private unindexGroup(group: LiveQueryGroup): void {
    for (let i = 0; i < group.indexedKeys.length; i++) {
      const ik = group.indexedKeys[i]!;
      const isEq = ik.startsWith("E:");
      const raw = ik.slice(2);
      const map = isEq ? this.eqIndex : this.tableWide;
      const bucket = map.get(raw);
      if (bucket) {
        bucket.delete(group.key);
        if (bucket.size === 0) map.delete(raw);
      }
    }
    group.indexedKeys.length = 0;
  }

  subscribe(params: {
    connId: string;
    subId: string;
    ws: LiveSocketHandle;
    release: string;
    path: string;
    args: Record<string, unknown>;
    serializedArgs: string;
    user: LiveUser | null;
    dependencies: ReadDependency[];
  }): LiveQueryGroup {
    // Replace any existing subscription with the same (connId, subId)
    this.unsubscribe(params.connId, params.subId);

    const key = LiveQueryRegistry.groupKey(params.release, params.path, params.serializedArgs, params.user);
    let group = this.groups.get(key);
    if (!group) {
      group = {
        key,
        release: params.release,
        path: params.path,
        args: params.args,
        user: params.user,
        dependencies: params.dependencies,
        indexedKeys: [],
        version: 1,
        subscribers: new Map(),
      };
      this.groups.set(key, group);
      this.indexGroup(group);
    } else if (params.dependencies.length > 0 && group.dependencies.length === 0) {
      group.dependencies = params.dependencies;
      this.indexGroup(group);
    }
    group.subscribers.set(params.connId + "\0" + params.subId, {
      connId: params.connId,
      subId: params.subId,
      ws: params.ws,
    });
    let connSubs = this.byConn.get(params.connId);
    if (!connSubs) this.byConn.set(params.connId, (connSubs = new Map()));
    connSubs.set(params.subId, key);
    return group;
  }

  updateDependencies(group: LiveQueryGroup, dependencies: ReadDependency[]): void {
    group.dependencies = dependencies;
    this.indexGroup(group);
  }

  unsubscribe(connId: string, subId: string): boolean {
    const connSubs = this.byConn.get(connId);
    if (!connSubs) return false;
    const key = connSubs.get(subId);
    if (!key) return false;
    connSubs.delete(subId);
    if (connSubs.size === 0) this.byConn.delete(connId);
    const group = this.groups.get(key);
    if (group) {
      group.subscribers.delete(connId + "\0" + subId);
      if (group.subscribers.size === 0) {
        this.unindexGroup(group);
        this.groups.delete(key);
      }
    }
    return true;
  }

  disconnect(connId: string): void {
    const connSubs = this.byConn.get(connId);
    if (!connSubs) return;
    for (const [subId, key] of connSubs) {
      const group = this.groups.get(key);
      if (group) {
        group.subscribers.delete(connId + "\0" + subId);
        if (group.subscribers.size === 0) {
          this.unindexGroup(group);
          this.groups.delete(key);
        }
      }
    }
    this.byConn.delete(connId);
  }

  getAllGroups(): LiveQueryGroup[] {
    return [...this.groups.values()];
  }

  matchChanges(changes?: readonly RowChange[]): LiveQueryGroup[] {
    if (this.groups.size === 0) return [];
    if (!changes || changes.length === 0) return [...this.groups.values()];

    const matchedKeys = new Set<string>();
    for (let i = 0; i < changes.length; i++) {
      const change = changes[i]!;
      const candidates = new Set<string>();
      const wide = this.tableWide.get(change.table);
      if (wide) {
        for (const k of wide) candidates.add(k);
      }
      const addRowEqKeys = (row: Record<string, unknown> | null | undefined) => {
        if (!row) return;
        for (const field in row) {
          const val = row[field];
          if (typeof val === "string" || typeof val === "number" || typeof val === "boolean") {
            const set = this.eqIndex.get(`${change.table}\0${field}\0${String(val)}`);
            if (set) {
              for (const k of set) candidates.add(k);
            }
          }
        }
      };
      addRowEqKeys(change.before);
      addRowEqKeys(change.after);
      for (const key of candidates) {
        if (matchedKeys.has(key)) continue;
        const group = this.groups.get(key);
        if (!group) continue;
        let hit = !change.before && !change.after;
        if (!hit) {
          for (let d = 0; d < group.dependencies.length; d++) {
            const dep = group.dependencies[d]!;
            if (
              (change.before && matchesReadDependency(dep, change.before, change.table)) ||
              (change.after && matchesReadDependency(dep, change.after, change.table))
            ) {
              hit = true;
              break;
            }
          }
        }
        if (hit) matchedKeys.add(key);
      }
    }

    const out: LiveQueryGroup[] = [];
    for (const key of matchedKeys) {
      const g = this.groups.get(key);
      if (g) out.push(g);
    }
    return out;
  }
}
