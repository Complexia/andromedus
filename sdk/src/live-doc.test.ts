import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { AndromedusClient } from "./client.js";
import { startLocalDevServer } from "./dev-server.js";
import { DOC_CLOSE, DocEngine, type DocObject, type DocPeer, type StoredDoc } from "./doc-engine.js";
import { LiveDoc, recordChanges, type LiveDocHost, type LiveDocOptions } from "./live-doc.js";
import type { AsyncOfflineStorage } from "./offline-storage.js";
import { createLiveServer } from "./server.js";
import type { LiveLifecycleHandlers, WebSocketLike } from "./types.js";

const wait = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
async function until(check: () => boolean, ms = 5_000) {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error("Timed out");
    await wait(5);
  }
}

class MemoryStorage implements AsyncOfflineStorage {
  entries = new Map<string, string>();
  async getItem(key: string) { return this.entries.get(key) ?? null; }
  async setItem(key: string, value: string) { this.entries.set(key, value); }
  async removeItem(key: string) { this.entries.delete(key); }
  async getAllKeys() { return [...this.entries.keys()]; }
}

/** A server that can crash, and a network that can fail. */
class World {
  disk = new Map<string, string>();
  engine!: DocEngine;
  online = true;
  sockets = new Set<{ drop(code?: number): void }>();
  private pages: LiveLifecycleHandlers[] = [];

  constructor(private commitMs = 20) { this.engine = this.boot(); }

  private boot(): DocEngine {
    return new DocEngine({
      commitMs: this.commitMs, broadcastMs: 5,
      store: {
        load: id => { const row = this.disk.get(id); return row ? JSON.parse(row) as StoredDoc : null; },
        commit: writes => {
          for (const write of writes) {
            const { json, version, seen } = write.snapshot();
            this.disk.set(write.id, JSON.stringify({ data: JSON.parse(json), version, seen }));
          }
        },
        release() {}, remove: id => { this.disk.delete(id); },
      },
    });
  }

  crash() {
    // Nothing in memory survives, not even what is about to be written.
    this.engine.reset(1006, "");
    this.engine = this.boot();
    this.disconnect();
  }
  disconnect(code = 1006) { for (const socket of [...this.sockets]) socket.drop(code); }
  wake() { for (const page of this.pages) page.onOnline(); }

  host(options: { user?: string; write?: boolean; refuse?: number } = {}): LiveDocHost {
    return {
      scope: "test", closed() {},
      lifecycle: { subscribe: handlers => { this.pages.push(handlers); return () => {}; } },
      connect: async (doc, clients) => {
        if (!this.online) throw new Error("offline");
        const listeners: Record<string, ((event: any) => void)[]> = { message: [], close: [], open: [], error: [] };
        const engine = this.engine;
        let open = true;
        const emit = (type: string, event: unknown) => { for (const listener of listeners[type]!) listener(event); };
        const drop = (code = 1006, reason = "") => {
          if (!open) return;
          open = false;
          this.sockets.delete(handle);
          if (engine === this.engine) engine.close(peer);
          emit("close", { code, reason });
        };
        const handle = { drop };
        const peer: DocPeer = {
          doc, user: options.user ?? "u1", write: options.write ?? true, clients, expiresAt: null,
          // Messages take time to arrive, in order, and die with the connection.
          send: data => { setTimeout(() => { if (open) emit("message", { data }); }, 2); },
          close: (code, reason) => { setTimeout(() => drop(code, reason), 0); },
        };
        this.sockets.add(handle);
        if (options.refuse) peer.close(options.refuse, "refused");
        else engine.open(peer);
        return {
          get readyState() { return open ? 1 : 3; },
          send: (data: string) => { setTimeout(() => { if (open && engine === this.engine) data === "ping" ? peer.send("pong") : engine.receive(peer, data); }, 2); },
          close: (code?: number) => drop(code),
          addEventListener: (type: string, listener: (event: any) => void) => { listeners[type]!.push(listener); },
        } as WebSocketLike;
      },
    };
  }

  stored(id: string) { const row = this.disk.get(id); return row ? (JSON.parse(row) as StoredDoc).data : undefined; }
}

const opened: LiveDoc<any>[] = [];
function open<T extends object = DocObject>(world: World, id: string, options?: LiveDocOptions, host = world.host()) {
  const doc = new LiveDoc<T>(id, host, { flushMs: 50, ...options });
  opened.push(doc);
  return doc;
}
afterEach(() => { for (const doc of opened.splice(0)) doc.dispose(); });

describe("recording changes", () => {
  const changes = (data: DocObject, edit: (draft: any) => unknown) => recordChanges(data, edit);

  test("ordinary code becomes the smallest change", () => {
    const data = { player: { x: 1, y: 2, bag: ["axe"] }, blocks: { "0,0": "dirt" }, name: "Ada" };
    const kept = structuredClone(data);
    expect(changes(data, d => {
      d.player.x += 5;
      d.player.y = 2;
      d.player.bag.push("map");
      d.blocks["1,0"] = "stone";
      delete d.blocks["0,0"];
      delete d.missing;
      d.extra = { a: undefined, when: new Date(0) };
    })).toEqual([
      { p: ["player", "x"], v: 6 }, { p: ["blocks", "1,0"], v: "stone" }, { p: ["blocks", "0,0"] },
      { p: ["extra"], v: { when: "1970-01-01T00:00:00.000Z" } }, { p: ["player", "bag"], v: ["axe", "map"] },
    ]);
    expect(data).toEqual(kept);
  });

  test("replacing an object sends only what is different", () => {
    const data = { player: { x: 1, y: 2 }, list: [1, 2] };
    expect(changes(data, d => { d.player = { ...d.player, x: 3 }; d.list = d.list.filter(() => true); })).toEqual([{ p: ["player", "x"], v: 3 }]);
    expect(changes(data, d => { d.list.push(3); d.list = [9]; })).toEqual([{ p: ["list"], v: [9] }]);
    expect(changes(data, d => { d.list.push(3); d.list = [1, 2]; })).toEqual([]);
  });

  test("a draft reads like the object it stands for", () => {
    const data = { a: { b: 1, c: null, d: [{ e: 1 }] } };
    changes(data, d => {
      expect(Object.keys(d.a)).toEqual(["b", "c", "d"]);
      expect("b" in d.a && !("z" in d.a) && d.a.hasOwnProperty("b")).toBe(true);
      expect([d.a.c, d.a.z, Array.isArray(d.a.d)]).toEqual([null, undefined, true]);
      expect(JSON.parse(JSON.stringify(d))).toEqual(data);
      d.a.d[0].e = 2;
      d.copy = d.a;
      expect(d.copy.d).toEqual([{ e: 2 }]);
    });
  });

  test("refuses what JSON cannot hold", () => {
    expect(() => changes({}, d => { d.x = NaN; })).toThrow("cannot be stored");
    expect(() => changes({}, d => { d.x = () => {}; })).toThrow("cannot be stored");
    expect(() => changes({}, async d => { d.x = 1; })).toThrow("not async");
    let leaked: any;
    changes({ a: {} }, d => { leaked = d.a; });
    expect(() => { leaked.x = 1; }).toThrow("after change()");
  });
});

describe("live documents", () => {
  test("changes show at once, reach others and are saved", async () => {
    const world = new World();
    const a = open<{ x?: number; coins?: number }>(world, "world/1"), b = open<{ x?: number; coins?: number }>(world, "world/1");
    a.change(d => { d.x = 1; });
    expect(a.data).toEqual({ x: 1 });
    expect([a.status, a.pending]).toEqual(["loading", true]);
    await a.saved();
    expect([a.pending, a.status, world.stored("world/1")]).toEqual([false, "live", { x: 1 }]);
    await until(() => b.data.x === 1);
    a.add("coins", 2);
    b.add("coins", 3);
    await Promise.all([a.saved(), b.saved()]);
    await until(() => a.data.coins === 5 && b.data.coins === 5);
    expect(world.stored("world/1")).toEqual({ x: 1, coins: 5 });
    const before = a.data;
    a.change(d => { d.x = 1; });
    expect(a.data).toBe(before);
  });

  test("someone joining does not reorder what was already applied", async () => {
    const world = new World(300);
    const a = open<{ k?: string }>(world, "world/1");
    await a.ready;
    a.change(d => { d.k = "first"; });
    await until(() => world.engine.loaded("world/1")?.version === 1);
    const b = open<{ k?: string }>(world, "world/1", {}, world.host({ user: "u2" }));
    await b.ready;
    b.change(d => { d.k = "second"; });
    await Promise.all([a.saved(), b.saved()]);
    expect([a.data, b.data, world.stored("world/1")]).toEqual([{ k: "second" }, { k: "second" }, { k: "second" }]);
  });

  test("offline changes survive a reload and arrive once", async () => {
    const world = new World(), persist = new MemoryStorage();
    type Save = { coins?: number; seen?: string; other?: number };
    const first = open<Save>(world, "user/u1", { persist });
    first.add("coins", 10);
    await first.saved();
    world.online = false;
    world.disconnect();
    expect(first.status).toBe("offline");
    first.add("coins", 5);
    first.change(d => { d.seen = "cave"; });
    first.dispose();
    await wait(20);

    // Someone else changes the document meanwhile.
    world.engine.change("user/u1", [{ p: ["other"], v: 1 }, { p: ["coins"], add: 100 }]);

    const second = open<Save>(world, "user/u1", { persist });
    await second.ready;
    expect([second.data, second.status, second.pending]).toEqual([{ coins: 15, seen: "cave" }, "offline", true]);
    second.add("coins", 1);
    world.online = true;
    world.wake();
    await second.saved();
    expect(second.data).toEqual({ coins: 116, seen: "cave", other: 1 });
    expect(world.stored("user/u1")).toEqual(second.data);
    await until(() => ![...persist.entries.keys()].some(key => key.includes(":queue:")));
    second.dispose();
    await wait(20);
    const third = open<Save>(world, "user/u1", { persist }, { ...world.host(), connect: () => Promise.reject(new Error("offline")) });
    await third.ready;
    expect(third.data).toEqual({ coins: 116, seen: "cave", other: 1 });
  });

  test("a failed queue transfer leaves the original offline edits intact", async () => {
    const world = new World(), persist = new MemoryStorage();
    const first = open(world, "user/u1", { persist });
    await first.ready;
    world.online = false;
    world.disconnect();
    first.add("coins", 7);
    first.dispose();
    const queue = () => [...persist.entries].find(([key]) => key.includes(":queue:"));
    await until(() => !!queue());
    const original = queue();
    persist.setItem = async () => { throw new Error("QuotaExceededError"); };
    const second = open(world, "user/u1", { persist });
    await second.ready;
    expect(second.data).toEqual({ coins: 7 });
    expect(queue()).toEqual(original);
  });

  test("no access, read-only and too large", async () => {
    const world = new World();
    const denied = open(world, "world/1", {}, world.host({ refuse: DOC_CLOSE.forbidden }));
    denied.set({ x: 1 });
    await expect(denied.saved()).rejects.toMatchObject({ code: "forbidden" });
    expect([denied.status, denied.error?.message]).toEqual(["denied", "refused"]);
    expect(() => denied.set({ x: 2 })).toThrow();

    const reader = open(world, "world/1", {}, world.host({ write: false }));
    await reader.ready;
    expect(() => reader.set({ x: 1 })).toThrow("read-only");

    const doc = open<{ a?: string; b?: string }>(world, "world/1");
    await doc.ready;
    const half = "x".repeat(600 * 1024);
    doc.change(d => { d.a = half; });
    expect(() => doc.change(d => { d.b = half; })).toThrow("at most 1 MiB");
    doc.change(d => { d.a = "small"; });
    doc.change(d => { d.b = half; });
    await doc.saved();
    expect(world.stored("world/1")).toEqual({ a: "small", b: half });
    expect(() => open(world, "nonsense")).toThrow("space/name");
  });

  test("everyone ends with the same document whatever fails", async () => {
    let seed = 5;
    const next = () => { seed = (Math.imul(seed, 1103515245) + 12345) & 0x7fffffff; return seed / 0x7fffffff; };
    await Promise.all(Array.from({ length: 60 }, async () => {
      // Long enough that crashes and new connections often hit unsaved changes.
      const world = new World(80);
      const counted = [0, 0, 0];
      type Shared = { total?: number; by?: Record<string, number>; field?: Record<string, number>; box?: Record<string, unknown> | number };
      const devices = [0, 1, 2].map(() => new MemoryStorage());
      const start = (i: number) => open<Shared>(world, "world/1", { persist: devices[i] }, world.host({ user: "u" + i }));
      const docs = [0, 1, 2].map(start);
      for (let step = 0; step < 150; step++) {
        const i = Math.floor(next() * 3), doc = docs[i]!, roll = next();
        if (roll < 0.05) world.crash();
        else if (roll < 0.1) for (const socket of world.sockets) { if (next() < 0.5) socket.drop(); }
        else if (roll < 0.13) {
          // Reload the page.
          doc.dispose();
          await (doc as unknown as { writing: Promise<void> }).writing;
          docs[i] = start(i);
          await docs[i]!.ready;
        } else if (roll < 0.4) { doc.add("total", 1); doc.add(["by", "u" + i], 1); counted[i]!++; }
        else if (roll < 0.7) doc.change(d => { (d.field ??= {})["k" + Math.floor(next() * 4)] = step; });
        else if (roll < 0.8) doc.change(d => { d.box = next() < 0.5 ? 1 : { step }; });
        else if (roll < 0.9) doc.change(d => { if (typeof d.box === "object") d.box["u" + i] = step; });
        if (next() < 0.6) { world.wake(); await wait(next() * 25); }
      }
      world.wake();
      const deadline = Date.now() + 15_000;
      await Promise.all(docs.map(async doc => {
        while (doc.pending && Date.now() < deadline) { world.wake(); await wait(20); }
      }));
      await wait(100);
      const stored = world.stored("world/1") as Shared;
      expect(stored.by).toEqual(Object.fromEntries(counted.map((count, i) => ["u" + i, count])));
      expect(stored.total).toBe(counted[0]! + counted[1]! + counted[2]!);
      for (const doc of docs) expect(doc.data).toEqual(stored);
    }));
  }, 30_000);
});

test("works end to end with the local server", async () => {
  const dir = mkdtempSync(join(tmpdir(), "live-docs-"));
  const options = { port: 0, cwd: dir, functionsDir: false, dbPath: join(dir, "dev.db"), project: "game" } as const;
  let dev = await startLocalDevServer(options);
  const client = (token?: string, url = dev.url) => new AndromedusClient({
    url, project: "game", publishableKey: dev.credentials.publishableKey, token, transport: "auto",
  });
  try {
    const server = createLiveServer({ url: dev.url, project: "game", secretKey: dev.credentials.secretKey });
    const token = async (id: string, grants = {}) => (await server.tokens.create({ user: { id }, ...grants })).token;
    const ada = client(await token("ada", { docs: ["world/1"] })), bob = client(await token("bob", { docsRead: ["world/1"] })), guest = client();

    const persist = new MemoryStorage();
    const switching = client(await token("ada", { docs: ["world/session"] }));
    const original = switching.doc("world/session", { persist });
    await original.ready;
    const next = await token("bob", { docs: ["world/session"] });
    original.add("privateEdit", 4);
    await switching.setToken(next);
    expect(original.data).toEqual({});
    expect(original.status).toBe("closed");
    await until(() => [...persist.entries.keys()].some(key => key.includes(":queue:")));
    const other = switching.doc("world/session", { persist });
    await other.ready;
    expect(other.pending).toBe(false);
    expect(other.data).toEqual({});
    switching.setTokenProvider(async () => next);
    expect(other.status).toBe("closed");
    const fromProvider = switching.doc("world/session", { persist });
    await fromProvider.ready;
    expect(fromProvider.pending).toBe(false);
    expect(fromProvider.data).toEqual({});
    switching.dispose();
    await server.docs.delete("world/session");

    const own = ada.doc<{ coins?: number }>("user/ada");
    expect(ada.doc("user/ada")).toBe(own as never);
    own.add("coins", 3);
    await own.saved();
    expect(await server.docs.get("user/ada")).toEqual({ id: "user/ada", data: { coins: 3 }, version: 1 });

    const world = ada.doc<{ x?: number; y?: number }>("world/1"), watching = bob.doc<{ x?: number; y?: number }>("world/1");
    await Promise.all([world.ready, watching.ready]);
    world.change(d => { d.x = 1; });
    await until(() => watching.data.x === 1);
    expect(() => watching.change(d => { d.x = 2; })).toThrow("read-only");
    await server.docs.change("world/1", [{ path: ["y"], value: 2 }, { path: ["x"], add: 1 }]);
    await until(() => watching.data.y === 2 && world.data.x === 2);

    for (const doc of [guest.doc("world/1"), bob.doc("user/ada"), guest.doc("user/ada")]) await until(() => doc.status === "denied");
    await server.docs.set("world/2", { fresh: true });
    expect((await server.docs.list("world")).map(doc => doc.id)).toEqual(["world/1", "world/2"]);
    expect((await server.docs.list("world", { after: "world/1", limit: 1 }))[0]).toMatchObject({ id: "world/2", version: 1, bytes: 14 });
    expect(await server.docs.delete("world/1")).toEqual({ deleted: true });
    await until(() => Object.keys(watching.data).length === 0);
    expect(await server.docs.get("world/1")).toBeNull();
    await expect(server.docs.get("bad")).rejects.toThrow("space/name");
    await expect(token("eve", { docPrefixes: ["world"] })).rejects.toThrow();
    await expect(token("eve", { docPrefixes: ["user/"] })).rejects.toThrow("one by one");

    own.add("coins", 1);
    await own.saved();
    for (const each of [ada, bob, guest]) each.dispose();
    const credentials = dev.credentials;
    await dev.close();
    dev = await startLocalDevServer({ ...options, credentials });
    const again = client(await (await createLiveServer({ url: dev.url, project: "game", secretKey: credentials.secretKey }).tokens.create({ user: { id: "ada" } })).token);
    const reopened = again.doc("user/ada");
    await reopened.ready;
    expect(reopened.data).toEqual({ coins: 4 });
    again.dispose();
  } finally {
    await dev.close();
    rmSync(dir, { recursive: true, force: true });
  }
}, 20_000);
