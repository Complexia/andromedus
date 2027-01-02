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
