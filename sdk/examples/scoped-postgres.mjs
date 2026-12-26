// External consumer. Uses only public package entrypoints and a caller-provided pg client.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { createAndromedusClient } from "andromedus";
import { createClientToken, createLiveServer } from "andromedus/server";
import { grantBinding } from "andromedus/realtime";
import { generateInvalidationSql, flushInvalidations } from "andromedus/postgres";

export async function exercise({ db, url, project, secretKey, secret }) {
  const schema = "trial_" + randomUUID().replaceAll("-", "");
  const config = { url, projectSlug: project, serverKey: secretKey };
  const live = createLiveServer({ url, project, secretKey });
  const tenant = "team:blue";
  const topic = tenant + ":notes";
  const jti = randomUUID();
  const key = await grantBinding("team", "blue");
  const token = await createClientToken({ secret, user: { id: "alice" }, expiresInSeconds: 300,
    claims: { jti, topics: [tenant, topic] } });
  await live.grants.register({ jti, expiry: Date.now() + 300000 }, [key]);
  const ready = Promise.withResolvers(), event = Promise.withResolvers(), closed = Promise.withResolvers();
  const client = createAndromedusClient({ url, project, token, waitForHello: true,
    tokenRotation: "reconnect-overlap", onReady: ready.resolve,
    onClose: e => { closed.resolve(e.code); return "stop"; } });
  const deadline = (p, label) => {
    const timeout = Promise.withResolvers();
    const timer = setTimeout(() => timeout.reject(new Error(label)), 6000);
    return Promise.race([p, timeout.promise]).finally(() => clearTimeout(timer));
  };
  await db.query(`CREATE SCHEMA ${schema}`);
  try {
    client.subscribe(topic, { onEvent: event.resolve });
    await deadline(ready.promise, "subscription");
    await db.query(`CREATE TABLE ${schema}.notes (team text NOT NULL, content text)`);
    const sql = generateInvalidationSql({ schema, table: "notes", tenantColumn: "team", prefix: "team", suffix: "notes" });
    await db.query(sql);
    await db.query(sql);
    const write = `INSERT INTO ${schema}.notes VALUES ('blue','private content')`;
    await db.query("BEGIN");
    await db.query(write);
    await db.query("ROLLBACK");
    const pending = `SELECT * FROM ${schema}._andromedus_invalidations WHERE published_at IS NULL`;
    assert.equal((await db.query(pending)).rowCount, 0);
    await db.query(`INSERT INTO ${schema}.notes VALUES (repeat('a',118),'over limit')`);
    assert.equal((await db.query(pending)).rowCount, 0);
    await db.query(write);
    assert.equal(JSON.stringify((await db.query(pending)).rows).includes("private content"), false);
    await db.query("BEGIN");
    const result = await flushInvalidations(db, { schema, config });
    assert.equal(result.published, 1, result.error);
    await db.query("COMMIT");
    assert.equal((await deadline(event.promise, "invalidation")).kind, "invalidate");
    await db.query(`UPDATE ${schema}.notes SET team = 'red' WHERE team='blue'`);
    assert.deepEqual((await db.query(pending)).rows[0].topics.sort(), [topic, "team:red:notes"]);
    await live.grants.revoke([key]);
    assert.equal(await deadline(closed.promise, "revocation"), 4001);
  } finally {
    client.dispose();
    await db.query("ROLLBACK");
    await db.query(`DROP SCHEMA ${schema} CASCADE`);
  }
}
