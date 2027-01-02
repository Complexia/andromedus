import { expect, test } from "bun:test";
import { SessionMemory } from "./session-memory";

test("commands publish only on commit and concurrent writers must retry", () => {
  const pool = new SessionMemory();
  const a = pool.begin("game:play", "one", 0),
    b = pool.begin("game:play", "one", 0);
  a.stage("first", 3000);
  expect(pool.begin("game:play", "one", 0).data).toBeNull();
  expect(a.ready(1)).toBe(true);
  a.commit();
  b.stage("loser", 3000);
  expect(b.ready(2)).toBe(false);
  expect(pool.begin("game:play", "two", 2).data).toBeNull();
  expect(pool.begin("other:play", "one", 2).data).toBeNull();
  const end = pool.begin("game:play", "one", 2);
  expect(end.data).toBe("first");
  end.stage(null, 0);
  expect(end.ready(2)).toBe(true);
  end.commit();
  expect(pool.begin("game:play", "one", 3).data).toBeNull();
});

test("capacity, byte and expiry limits require no background cleanup", () => {
  const pool = new SessionMemory();
  for (let i = 0; i < 128; i++) {
    const entry = pool.begin("game:play", String(i), 0);
    entry.stage("ok", 100);
    expect(entry.ready(0)).toBe(true);
    entry.commit();
  }
  const extra = pool.begin("game:play", "new", 1);
  expect(() => extra.stage("🙂".repeat(5000), 100)).toThrow();
  expect(() => extra.stage("bad", 3600002)).toThrow();
  extra.stage("ok", 200);
  expect(() => extra.ready(1)).toThrow();
  expect(extra.ready(101)).toBe(true);
  expect(extra.ready(201)).toBe(false);
  expect(pool.begin("game:play", "0", 101).data).toBeNull();
});

test("compact votes bind the seat and deadline and have an independent bounded pool", () => {
  const pool = new SessionMemory();
  const vote = JSON.stringify({ actor: "a", until: 30000, fingerprint: "a".repeat(64) });
  const room = pool.begin("f", "cup:0", 0, true);
  expect(() => room.stage(vote, 30000, "b")).toThrow();
  expect(() => room.stage(vote, 30001, "a")).toThrow();
  expect(() => room.stage(vote, 20000, "a")).toThrow();
  expect(() => room.stage("x".repeat(2049), 30000, "a")).toThrow();
  for (let i = 0; i < 256; i++) {
    const m = pool.begin("f", "cup:" + i, 0, true);
    m.stage(vote, 30000, "a");
    expect(m.ready(0)).toBe(true);
    m.commit();
  }
  const next = pool.begin("f", "cup:0", 1, true);
  expect(() => next.stage(null, 31000)).toThrow();
  expect(() => next.stage(vote, 30000, "a")).toThrow();
  const overflow = pool.begin("f", "second:0", 10, true);
  overflow.stage(JSON.stringify({ actor: "b", until: 30010, fingerprint: "b".repeat(64) }), 30010, "b");
  expect(() => overflow.ready(10)).toThrow();
  const normal = pool.begin("f", "ordinary", 0);
  normal.stage("normal", 100);
  expect(normal.ready(10)).toBe(true);
  expect(overflow.ready(30000)).toBe(true);
});
