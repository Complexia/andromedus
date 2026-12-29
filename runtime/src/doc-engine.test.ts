import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import {
  applyDocOps, diffDoc, docAccess, DocEngine, DocLog, parseDocId, parseDocOps,
  type DocObject, type DocOp, type DocPeer, type DocServerMessage, type DocValue,
} from "./doc-engine";
import { DocJournal, type JournalSql } from "./doc-journal";

function random(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function randomOp(next: () => number): DocOp {
  const keys = ["a", "b", "c"];
  const p = Array.from({ length: 1 + Math.floor(next() * 3) }, () => keys[Math.floor(next() * 3)]!);
  const kind = next();
  if (kind < 0.25) return { p };
  if (kind < 0.5) return { p, add: Math.floor(next() * 10) };
  if (kind < 0.53) return { p: [], v: { a: 1 } };
  const values: DocValue[] = [1, "text", null, {}, { a: 2 }, { b: { c: 3 } }, [1, 2]];
  return { p, v: values[Math.floor(next() * values.length)]! };
}

const clone = <T>(value: T): T => JSON.parse(JSON.stringify(value)) as T;

test("the SDK applies exactly the same rules", () => {
  const sdk = import.meta.dir + "/../../sdk/src/doc-engine.ts";
  if (!existsSync(sdk)) return;
  expect(readFileSync(sdk, "utf8")).toBe(readFileSync(import.meta.dir + "/doc-engine.ts", "utf8"));
});

describe("changes", () => {
  test("set, delete and add at any depth without touching the original", () => {
    const before = { player: { x: 1, bag: ["axe"] }, coins: 5 };
    const kept = clone(before);
    expect(applyDocOps(before, [
      { p: ["player", "x"], v: 2 }, { p: ["coins"], add: 3 }, { p: ["world", "blocks", "1,2"], v: "stone" },
      { p: ["player", "bag"] }, { p: ["score"], add: 10 },
    ])).toEqual({ player: { x: 2 }, coins: 8, world: { blocks: { "1,2": "stone" } }, score: 10 });
    expect(before).toEqual(kept);
  });

  test("a change that cannot apply does nothing at all", () => {
    const doc = { name: "Ada", list: [1] };
    expect(applyDocOps(doc, [
      { p: ["name", "first"], v: "A" }, { p: ["list", "0"], v: 2 }, { p: ["name"], add: 1 },
      { p: ["missing", "deep"] }, { p: ["constructor", "name"] },
    ])).toEqual({ name: "Ada", list: [1] });
  });

  test("values are not shared between a stored change and the document", () => {
    const op: DocOp = { p: ["a"], v: { n: 1 } };
    const owned = new WeakSet<object>();
    let doc = applyDocOps({}, [op], owned);
    doc = applyDocOps(doc, [{ p: ["a", "n"], add: 1 }], owned);
    expect(doc).toEqual({ a: { n: 2 } });
    expect(op.v).toEqual({ n: 1 });
  });

  test("a compacted log always gives the same document", () => {
    const next = random(7);
    for (let round = 0; round < 20_000; round++) {
      const start = applyDocOps({}, Array.from({ length: 3 }, () => randomOp(next)));
      const ops = Array.from({ length: 1 + Math.floor(next() * 10) }, () => randomOp(next));
      const log = new DocLog();
      log.push(ops);
      const expected = applyDocOps(start, ops);
      const actual = applyDocOps(start, log.list());
      if (!Bun.deepEquals(actual, expected)) expect({ start, ops, actual }).toEqual({ start, ops, actual: expected });
    }
  });

  test("a busy field stays one change", () => {
    const log = new DocLog();
    for (let i = 0; i < 1000; i++) log.push([{ p: ["x"], v: i }, { p: ["coins"], add: 1 }]);
    expect(log.list()).toEqual([{ p: ["coins"], add: 1000 }, { p: ["x"], v: 999 }]);
  });

  test("a difference is as small as what changed", () => {
    const before = { a: { x: 1, y: 2 }, list: [1, 2], gone: true };
    const after = { a: { x: 1, y: 3 }, list: [1, 2, 3], fresh: { deep: 1 } };
    expect(diffDoc(before, after)).toEqual([
      { p: ["gone"] }, { p: ["a", "y"], v: 3 }, { p: ["list"], v: [1, 2, 3] }, { p: ["fresh"], v: { deep: 1 } },
    ]);
    const next = random(11);
    for (let round = 0; round < 5000; round++) {
      const [a, b] = [0, 1].map(() => applyDocOps({}, Array.from({ length: 8 }, () => randomOp(next)))) as [DocObject, DocObject];
      expect(applyDocOps(a, diffDoc(a, b))).toEqual(b);
    }
  });

  test("refuses malformed changes", () => {
    let deep: unknown = 1;
    for (let i = 0; i < 40; i++) deep = [deep];
    for (const bad of [
      null, [], {}, [1], [{}], [{ p: "a", v: 1 }], [{ p: [1], v: 1 }], [{ p: ["__proto__", "x"], v: 1 }], [{ p: [], v: [1] }],
      [{ p: [] }], [{ p: [], add: 1 }], [{ p: ["a"], add: "1" }], [{ p: ["a"], add: null }], [{ p: ["a"], v: deep }],
      [{ p: ["x".repeat(257)], v: 1 }], Array.from({ length: 5001 }, () => ({ p: ["a"], v: 1 })),
    ]) expect(() => parseDocOps(bad)).toThrow();
    const hostile = parseDocOps(JSON.parse('[{"p":["a"],"v":{"__proto__":{"admin":true}}},{"p":["a","b"],"v":1}]'));
    expect((applyDocOps({}, hostile).a as { admin?: boolean }).admin).toBeUndefined();
    expect(({} as { admin?: boolean }).admin).toBeUndefined();
  });
});

describe("access", () => {
  const user = (claims: Record<string, unknown> = {}) => ({ id: "u1", claims });

  test("only a signed-in user's own document needs no grant", () => {
    expect(docAccess("user/u1", user())).toBe("write");
    expect(docAccess("user/u2", user())).toBeNull();
    expect(docAccess("user/u1:extra", user())).toBeNull();
    expect(docAccess("players/u1", user())).toBeNull();
    expect(docAccess("world/1", null)).toBeNull();
    // Open projects share everything except what belongs to a user.
    expect(docAccess("world/1", null, true)).toBe("write");
    expect(docAccess("user/u1", null, true)).toBeNull();
  });

  test("grants are exact, by prefix or read-only", () => {
    expect(docAccess("world/1", user({ docs: ["world/1"] }))).toBe("write");
    expect(docAccess("world/10", user({ docs: ["world/1"] }))).toBeNull();
    expect(docAccess("world/10", user({ docPrefixes: ["world/"] }))).toBe("write");
    expect(docAccess("worlds/1", user({ docPrefixes: ["world"] }))).toBeNull();
    expect(docAccess("user/u2", user({ docPrefixes: ["user/"] }))).toBeNull();
    expect(docAccess("user/u2", user({ docs: ["user/u2"] }))).toBe("write");
    expect(docAccess("world/1", user({ docsRead: ["world/1"] }))).toBe("read");
    expect(docAccess("world/1", user({ docs: "world/1", docPrefixes: { 0: "world/" } }))).toBeNull();
  });

  test("ids name a space and a document", () => {
    expect(parseDocId("user/auth0|a/b c")).toEqual({ id: "user/auth0|a/b c", space: "user", name: "auth0|a/b c" });
    for (const bad of ["", "world", "/x", "world/", " a/b", "a b/c", "a/b\n", "a/" + "x".repeat(400), null, 5])
      expect(() => parseDocId(bad)).toThrow();
  });
});

// ---------------------------------------------------------------------------

function journalSql(db: Database, written = { rows: 0 }): JournalSql {
  return {
    exec: <T extends Record<string, unknown>>(query: string, ...params: unknown[]) => {
      const statement = db.query(query);
      if (/^\s*SELECT/i.test(query)) return statement.all(...params as []) as T[];
      written.rows += statement.run(...params as []).changes;
      return [];
    },
    transaction: run => db.transaction(run)(),
  };
}

function peer(doc: string, options: Partial<DocPeer> = {}) {
  const messages: DocServerMessage[] = [];
  const closed: number[] = [];
  const it: DocPeer & { messages: DocServerMessage[]; closed: number[]; take(): DocServerMessage[] } = {
    doc, user: "u1", write: true, clients: ["c1"], expiresAt: null,
    send: text => { messages.push(JSON.parse(text) as DocServerMessage); },
    close: code => { closed.push(code); },
    messages, closed, take: () => messages.splice(0), ...options,
  };
  return it;
}
const change = (c: string, n: number, ...ops: DocOp[]) => JSON.stringify({ t: "change", c, n, ops });

describe("engine", () => {
  function setup(slots = 300) {
    const db = new Database(":memory:"), written = { rows: 0 };
    const boot = () => {
      const journal = new DocJournal(journalSql(db, written), slots);
      return Object.assign(new DocEngine({ store: journal, commitMs: 60_000, broadcastMs: 60_000, failed: error => { throw error; } }), { journal });
    };
    return { db, written, boot };
  }

  test("a space that is only read stores nothing", () => {
    const { db, boot } = setup();
    const engine = boot();
    expect(engine.read("world/1")).toEqual({ data: {}, version: 0 });
    const p = peer("world/1");
    engine.open(p);
    engine.close(p);
    expect(db.query("SELECT count(*) AS n FROM sqlite_master").get()).toEqual({ n: 0 });
  });

  test("many players and changes cost one row per commit", () => {
    const { written, boot } = setup();
    const engine = boot();
    const players = Array.from({ length: 200 }, (_, i) => peer("players/" + i, { user: "u" + i }));
    for (const p of players) { engine.open(p); engine.receive(p, change("c1", 1, { p: ["x"], v: 0 })); }
    engine.commit();
    written.rows = 0;
    for (let tick = 2; tick < 32; tick++) {
      for (const p of players) for (let i = 0; i < 5; i++)
        engine.receive(p, change("c1", tick * 10 + i, { p: ["x"], v: tick * 10 + i }));
      engine.commit();
    }
    expect(written.rows).toBe(30);
    expect(players[0]!.messages.at(-1)).toEqual({ t: "saved", b: [["c1", 314]] });
  });

  test("everyone sees one order, and saved only after it is stored", () => {
    const { boot } = setup();
    const engine = boot();
    const a = peer("world/1"), b = peer("world/1", { user: "u2", clients: ["c2"] });
    engine.open(a);
    engine.receive(a, change("c1", 1, { p: ["x"], v: 1 }));
    expect(a.take()).toEqual([{ t: "state", v: 0, seen: {}, saved: {}, data: {} }]);
    engine.open(b);
    // Alone until now, so `a` is told its change came before what follows.
    expect(a.take()).toEqual([{ t: "ok", b: [["c1", 1]] }]);
    expect(b.take()).toEqual([{ t: "state", v: 1, seen: {}, saved: {}, data: { x: 1 } }]);
    engine.receive(b, change("c2", 1, { p: ["x"], v: 2 }));
    engine.receive(a, change("c1", 2, { p: ["y"], v: 3 }));
    engine.commit();
    const order = { t: "changes", b: [["c2", 1, [{ p: ["x"], v: 2 }]], ["c1", 2, [{ p: ["y"], v: 3 }]]] };
    expect(a.take()).toEqual([order, { t: "saved", b: [["c1", 2]] }] as never);
    expect(b.take()).toEqual([order, { t: "saved", b: [["c2", 1]] }] as never);
    expect(engine.read("world/1")).toEqual({ data: { x: 2, y: 3 }, version: 3 });
  });

  test("a resent change is applied once and still confirmed", () => {
    const { boot } = setup();
    const engine = boot();
    const a = peer("world/1");
    engine.open(a);
    engine.receive(a, change("c1", 1, { p: ["n"], add: 1 }));
    // The connection drops before the commit. Another picks up its changes.
    const b = peer("world/1", { clients: ["c9", "c1"] });
    engine.open(b);
    engine.close(a);
    expect(b.take()).toEqual([{ t: "state", v: 1, seen: { c1: 1 }, saved: { c1: 0 }, data: { n: 1 } }]);
    engine.receive(b, change("c1", 1, { p: ["n"], add: 1 }));
    engine.commit();
    expect(b.take()).toEqual([{ t: "saved", b: [["c1", 1]] }]);
    engine.receive(b, change("c1", 1, { p: ["n"], add: 1 }));
    expect(b.take()).toEqual([{ t: "saved", b: [["c1", 1]] }]);
    expect(engine.read("world/1").data).toEqual({ n: 1 });
    // The same client id from another user is somebody else.
    const c = peer("world/1", { user: "u2" });
    engine.open(c);
    engine.receive(c, change("c1", 1, { p: ["n"], add: 1 }));
    expect(engine.read("world/1").data).toEqual({ n: 2 });
  });

  test("a lost acknowledgment survives client churn, snapshots and restarts", () => {
    const { db, boot } = setup(3);
    const engine = boot();
    const id = "world/busy";
    const add = (n: number) => change("c1", n, { p: ["n"], add: 1 });
    for (let i = 0; i < 100; i++) {
      const p = peer(id, { user: "player" + i });
      engine.open(p);
      engine.receive(p, add(1));
      engine.close(p);
    }
    expect(engine.journal.load(id)?.seen).toHaveLength(64);
    const after = boot();
    const first = peer(id, { user: "player0" });
    after.open(first);
    expect(first.take()).toEqual([{ t: "state", v: 100, seen: { c1: 1 }, saved: { c1: 1 }, data: { n: 100 } }]);
    after.receive(first, add(1));
    expect(first.take()).toEqual([{ t: "saved", b: [["c1", 1]] }]);
    after.receive(first, add(2));
    const reconnect = peer(id, { user: "player0" });
    after.open(reconnect);
    expect(reconnect.take()).toEqual([{ t: "state", v: 101, seen: { c1: 2 }, saved: { c1: 1 }, data: { n: 101 } }]);
    after.close(first);
    after.close(reconnect);
    const fresh = boot();
    const next = peer(id, { user: "player1", clients: [] });
    fresh.open(next);
    fresh.receive(next, add(1));
    expect(fresh.read(id)).toEqual({ version: 101, data: { n: 101 } });
    fresh.remove(id);
    expect(db.query("SELECT count(*) AS n FROM docs_receipts").get()).toEqual({ n: 0 });
  });

  test("many simultaneous writers can create a new document before storage exists", () => {
    const { boot } = setup();
    const engine = boot();
    const peers = Array.from({ length: 70 }, (_, i) => peer("world/1", { user: "player" + i }));
    for (const p of peers) engine.open(p);
    for (const p of peers) engine.receive(p, change("c1", 1, { p: ["n"], add: 1 }));
    engine.commit();
    for (const p of peers) engine.close(p);
    expect(boot().read("world/1").data).toEqual({ n: peers.length });
  });

  test("a crash loses only what was never confirmed", () => {
    for (let seed = 1; seed <= 60; seed++) {
      const next = random(seed);
      const { boot } = setup(5);
      let engine = boot();
      let peers = new Map<string, ReturnType<typeof peer>>();
      let live = new Map<string, DocObject>(), durable = new Map<string, DocObject>(), n = 0;
      const ids = ["w/1", "w/2", "w/3", "w/4"];
      for (let step = 0; step < 300; step++) {
        const id = ids[Math.floor(next() * ids.length)]!, roll = next();
        if (roll < 0.1) {
          const p = peers.get(id);
          // Closing the last connection also commits everything pending.
          if (p) { engine.close(p); peers.delete(id); if (!engine.busy) durable = new Map([...live].map(([k, v]) => [k, clone(v)])); }
        } else if (roll < 0.3) {
          engine.commit();
          durable = new Map([...live].map(([k, v]) => [k, clone(v)]));
        } else if (roll < 0.34) {
          engine.reset(1012, "crash");
          engine = boot();
          peers = new Map();
          live = new Map([...durable].map(([k, v]) => [k, clone(v)]));
        } else if (roll < 0.36) {
          engine.remove(id);
          live.set(id, {});
          durable.set(id, {});
        } else {
          let p = peers.get(id);
          if (!p) { p = peer(id); peers.set(id, p); engine.open(p); }
          const ops = [randomOp(next), randomOp(next)];
          engine.receive(p, change("c1", ++n, ...ops));
          live.set(id, applyDocOps(live.get(id) ?? {}, ops));
        }
      }
      engine.commit();
      engine.reset(1012, "crash");
      const after = boot();
      for (const id of ids) expect(after.read(id).data).toEqual(live.get(id) ?? {});
    }
  }, 20_000);

  test("deleting leaves nothing behind", () => {
    const { db, boot } = setup();
    const engine = boot();
    const a = peer("world/1"), other = peer("world/2");
    engine.open(a);
    engine.open(other);
    for (let n = 1; n < 5; n++) {
      engine.receive(a, change("c1", n, { p: ["secret"], v: "hunter" + n }));
      engine.receive(other, change("c1", n, { p: ["n"], v: n }));
      engine.commit();
    }
    a.take();
    engine.remove("world/1");
    expect(a.take()).toEqual([{ t: "state", v: 0, seen: { c1: 4 }, saved: { c1: 4 }, data: {} }]);
    expect(JSON.stringify([db.query("SELECT * FROM docs").all(), db.query("SELECT * FROM docs_journal").all()])).not.toContain("hunter");
    engine.reset(1012, "crash");
    expect(boot().read("world/1")).toEqual({ data: {}, version: 0 });
    expect(boot().read("world/2").data).toEqual({ n: 4 });
  });

  test("size, permission and token limits", () => {
    const { boot } = setup();
    const engine = boot();
    const a = peer("world/1");
    engine.open(a);
    const half = "x".repeat(600 * 1024);
    engine.receive(a, change("c1", 1, { p: ["a"], v: half }));
    engine.receive(a, change("c1", 2, { p: ["b"], v: half }));
    expect(a.messages.find(m => m.t === "reject")).toMatchObject({ n: 2, error: "payload_too_large" });
    // Replacing a field near the limit still works.
    engine.receive(a, change("c1", 3, { p: ["a"], v: half + "y" }));
    expect((engine.read("world/1").data.a as string).length).toBe(half.length + 1);
    expect(() => engine.change("world/1", [{ p: ["b"], v: half }])).toThrow(RangeError);

    const reader = peer("world/1", { user: "u2", write: false, clients: ["r"] });
    engine.open(reader);
    expect(reader.take()[0]).toMatchObject({ t: "state", ro: true });
    engine.receive(reader, change("r", 1, { p: ["a"], v: 1 }));
    expect(reader.take()).toMatchObject([{ t: "reject", error: "forbidden" }]);

    const late = peer("world/1", { user: "u3", clients: ["l"], expiresAt: Date.now() - 1 });
    engine.open(late);
    engine.receive(late, change("l", 1, { p: ["a"], v: 1 }));
    expect(late.closed).toEqual([4401]);
    for (const text of ["", "{}", '{"t":"change","c":"a b","n":1,"ops":[]}', '{"t":"change","c":"c1","n":0,"ops":[]}']) {
      const bad = peer("world/1");
      engine.receive(bad, text);
      expect(bad.closed).toEqual([4400]);
    }
  });

  test("a failed write disconnects instead of pretending", () => {
    let fail = false, error: unknown;
    const journal = new DocJournal(journalSql(new Database(":memory:")));
    const store = Object.assign(Object.create(journal) as DocJournal, {
      commit: (...args: Parameters<DocJournal["commit"]>) => { if (fail) throw new Error("disk"); journal.commit(...args); },
    });
    const engine = new DocEngine({ store, failed: e => { error = e; } });
    const a = peer("world/1");
    engine.open(a);
    engine.receive(a, change("c1", 1, { p: ["x"], v: 1 }));
    engine.commit();
    fail = true;
    engine.receive(a, change("c1", 2, { p: ["x"], v: 2 }));
    a.take();
    engine.commit();
    expect([a.closed, a.messages, (error as Error).message]).toEqual([[1011], [], "disk"]);
    expect(engine.read("world/1").data).toEqual({ x: 1 });
  });

  test("a server change keeps a lone client's order", () => {
    const { boot } = setup();
    const engine = boot();
    const a = peer("world/1");
    engine.open(a);
    a.take();
    engine.receive(a, change("c1", 1, { p: ["x"], v: 1 }));
    engine.change("world/1", [{ p: ["x"], v: 5 }]);
    engine.receive(a, change("c1", 2, { p: ["y"], v: 1 }));
    engine.change("world/1", [{ p: ["y"], v: 6 }]);
    engine.commit();
    expect(a.take()).toEqual([
      { t: "ok", b: [["c1", 1]] }, { t: "changes", b: [["", 0, [{ p: ["x"], v: 5 }]]] },
      { t: "ok", b: [["c1", 2]] }, { t: "changes", b: [["", 0, [{ p: ["y"], v: 6 }]]] },
      { t: "saved", b: [["c1", 2]] },
    ]);
  });

  test("lists a space from its stored rows", () => {
    const { boot } = setup();
    const engine = boot();
    for (const id of ["a/2", "a/1", "ab/1", "b/1"]) engine.change(id, [{ p: ["x"], v: 1 }]);
    engine.commit();
    expect(engine.journal.list("a/", undefined, 10).map(d => d.id)).toEqual(["a/1", "a/2"]);
    expect(engine.journal.list("a/", "a/1", 10)).toMatchObject([{ id: "a/2", version: 1, bytes: 7 }]);
  });
});
