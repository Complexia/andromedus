import { expect, test } from "bun:test";
import { createRealtimeGrants, grantBinding } from "./realtime.js";
import { deliverInvalidations, generateInvalidationSql } from "./postgres.js";

test("grant updates require explicit acknowledgement, batch revocations and never split registration", async () => {
  const keys = await Promise.all(Array.from({length:101}, (_, i) => grantBinding("team", String(i))));
  const batches: number[] = [];
  const grants = createRealtimeGrants({ url: "https://example.com", projectSlug: "trial", serverKey: "demo" }, {
    fetch: async (_, init) => {
      expect(init?.redirect).toBe("error");
      const body = JSON.parse(String(init?.body));
      batches.push(body.bindings.length);
      return Response.json({ applied: batches.length === 1 });
    },
  });
  await expect(grants.register({jti:"one", expiry: Date.now()+5000}, keys)).rejects.toThrow();
  expect(batches).toEqual([]);
  await expect(grants.revoke(keys)).rejects.toThrow();
  expect(batches).toEqual([100,1]);
});

test("invalidations acknowledge only confirmed rows across coalesced topics", async () => {
  const rows = [1,2,3].map(seq => ({seq, ownerUserId:"a", suffixes:[seq === 3 ? "y" : "x"],topics:[]}));
  const confirmed: number[] = [];
  const result = await deliverInvalidations(rows, 200, async id => "team:"+id, async topics => {
    expect(topics).toEqual(["team:a:x","team:a:y"]);
    return {ok:true, skipped:false, seqs:{"team:a:x":4}, delivered:1, batches:1};
  }, async ids => { confirmed.push(...ids); });
  expect(result.ok).toBe(false);
  expect(confirmed).toEqual([1,2]);
});

test("topic-only SQL accepts simple tenant identifiers", () => {
  const source = {table:"notes",tenantColumn:"tenant", prefix:"team",suffix:"notes"};
  expect(generateInvalidationSql(source)).toContain('OLD."tenant"');
  expect(generateInvalidationSql(source)).toContain("{1,117}");
  expect(() => generateInvalidationSql({...source,prefix:"a".repeat(63),suffix:"b".repeat(63)})).toThrow();
  expect(() => generateInvalidationSql({...source,table:"public.notes"})).toThrow();
  expect(() => generateInvalidationSql({...source,prefix:"team:"})).toThrow();
});

import { createInvalidationStore, RealtimeOutboxRelay, type InvalidationConnection } from "./postgres.js";

test("audience outbox uses bound values, partial confirmation, opt-in expiry and capped monitoring", async () => {
  expect(() => createInvalidationStore({ table: "x.y" })).toThrow();
  const store = createInvalidationStore({ schema: "app", table: "outbox", layout: "audience-ms" });
  const calls: [string, unknown[]][] = [];
  const db: InvalidationConnection = { async query(sql, args = []) {
    calls.push([sql, args]);
    if (sql.startsWith("SELECT count")) return { rows: [{pending:"4"}] };
    return { rows: [1,2].map(seq => ({ seq, topics: [], created_at: seq * 100,
      owner_user_id: "test", suffixes: ["s" + seq] })), rowCount: 1 };
  }};
  const invalidate = async () => ({ok:true as const,skipped:false as const,seqs:{"team:test:s1":7},delivered:1,batches:1});
  await expect(store.flush(db, { invalidate })).rejects.toThrow();
  expect(calls).toHaveLength(0);
  const relay = new RealtimeOutboxRelay({
    channel: "events", connectionString: "", createListenerClient() { throw Error("unexpected"); },
    processBatch: () => store.flush(db, { invalidate, resolveAudience: async id => "team:"+id, now: () => 600 }),
    prune: () => store.prune(db),
  });
  expect((await relay.flushOnce())?.failed).toBe(1);
  expect(relay.stats).toMatchObject({failedBatches:1,unconfirmedRows:1,lastAcknowledgedAgeMs:500});
  expect(calls[0]?.[0]).toContain('FROM "app"."outbox"');
  expect(calls[1]?.[1]).toEqual([[1],600]);
  expect(await store.backlog(db,3)).toEqual({pending:3,truncated:true});
  expect(calls[2]?.[1]).toEqual([4]);
  expect((await store.prune(db)).deletedStalePending).toBe(0);
  expect(calls).toHaveLength(4);
  await store.prune(db,{publishedMaxAgeMs:0,stalePendingMaxAgeMs:200,now:()=>600,limit:3});
  expect(calls[4]?.[0]).toContain("FOR UPDATE SKIP LOCKED");
  expect(calls[4]?.[1]).toEqual([400,3]);
});
