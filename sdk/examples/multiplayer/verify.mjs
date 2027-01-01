import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { testApp } from "andromedus/test";
import { startLocalDevServer } from "andromedus/dev";
import { createClientToken } from "andromedus/server";
import { AndromedusClient, makeFunctionReference as ref } from "andromedus";
import { grid, advance, distance, replay, limit, follow, acceptPosition } from "./circuit.mjs";

const room = "river";
const app = await testApp();
const user = (id) => app.asUser(id, { claims: { room, topics: ["auth:stream:locked:race-river"] } });
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
async function until(predicate) {
  for (let i = 0; i < 200 && !predicate(); i++) await delay(20);
  assert.ok(predicate());
}
try {
  const a = await user("driver1"),
    b = await user("driver2");
  await assert.rejects(app.anonymous().query("race:times", { room }));
  await assert.rejects(b.mutation("camp:act", { room: "foreign", revision: 0, action: "0" }));
  await assert.rejects(a.query("board:list", { room: "foreign" }));

  const car = grid();
  let inputs = "";
  while (car.at < distance && inputs.length < limit) {
    advance(car, 4);
    inputs += "4";
  }
  assert.ok(replay(inputs));
  const first = await a.mutation("race:start", { room });
  const { run } = await a.mutation("race:start", { room });
  const finish = (run, inputs) => a.mutation("race:finish", { room, run, inputs });
  assert.equal(await finish(first.run, inputs), false);
  for (const bad of ["", "1", "fake", inputs.slice(1), inputs + "4", "4".repeat(limit + 1)])
    assert.equal(await finish(run, bad), false);
  assert.equal(await b.mutation("race:finish", { room, run, inputs }), false);
  assert.equal(await finish(run, inputs), true);
  assert.equal(await finish(run, inputs), false);
  assert.deepEqual(await b.query("race:times", { room }), [{ owner: "driver1", best: inputs.length }]);

  let peer;
  const stream = a.client.stream("race-river", { restricted: true, onBatch() {} });
  const listener = b.client.stream("race-river", {
    restricted: true,
    onBatch: (batch) => {
      peer = batch[0];
    },
  });
  await until(() => stream.send(Uint8Array.of(42)) && peer?.data[0] === 42);
  assert.equal(peer.userId, "driver1");
  stream.close();
  listener.close();

  const mark = (body) => ({
    room,
    body,
    key: randomUUID(),
    ink: 0,
    x: 10,
    y: 10,
    rev: 0,
    removed: false,
  });
  const note = mark("#Meet at camp"),
    stroke = mark("[1,2,3,4]");
  let board = [];
  const stop = b.watch("board:list", { room }, (list) => {
    board = list;
  });
  const apply = (actor, data) => actor.mutation("board:apply", data);
  await Promise.all([apply(a, note), apply(b, stroke)]);
  await until(() => board.length === 2);
  assert.equal(await apply(a, note), "saved");
  const { owner, _id, ...view } = board.find((m) => m.key === note.key);
  assert.equal(owner, "driver1");
  assert.equal(_id, note.key);
  assert.equal(await apply(b, { room, ...view, removed: false, x: 40 }), "saved");
  assert.equal(await apply(a, { ...note, rev: 1, x: 50 }), "conflict");
  assert.equal(await apply(b, { ...note, rev: 2, removed: true }), "conflict");
  await until(() => board.some((m) => m.x === 40));
  b.client.disconnect();
  assert.equal(await apply(a, { ...note, rev: 2, removed: true }), "saved");
  assert.equal(await apply(a, note), "conflict");
  b.client.connect();
  await until(() => board.length === 1 && board[0].key === stroke.key);
  stop();

  const act = (actor, action, revision) => actor.mutation("camp:act", { room, action, revision });
  assert.equal(await act(a, "build", 0), false);
  const race = await Promise.all([act(a, "0", 0), act(b, "0", 0)]);
  assert.equal(race.filter(Boolean).length, 1);
  const winner = race[0] ? a : b,
    other = race[0] ? b : a;
  assert.equal((await other.query("camp:snapshot", { room })).bag.wood, 0);
  assert.equal(await act(winner, "0", 1), false);
  let revision = 1;
  for (const action of [
    "2",
    "axe",
    "3",
    "stoke",
    "1",
    "7",
    "build",
    "0",
    "stoke",
    "4",
    "2",
    "build",
    "6",
    "stoke",
    "1",
    "7",
    "build",
  ]) {
    assert.equal(await act(winner, action, revision++), true, action);
  }
  const end = await other.query("camp:snapshot", { room });
  assert.equal(end.world.tower, 3);
  assert.equal(await act(other, "restart", revision), true);
  const fresh = await winner.query("camp:snapshot", { room });
  assert.equal(fresh.world.season, 2);
  assert.ok(fresh.bag.level > 1 && fresh.bag.axe);
} finally {
  await app.close();
}

// Restart a real disk-backed server, including its socket and database handles.
const dir = await mkdtemp(join(tmpdir(), "playroom-"));
try {
  for (const phase of ["save", "read"]) {
    const server = await startLocalDevServer({
      port: 0,
      dbPath: join(dir, "db"),
      storageBackend: "sqlite",
      persistCredentials: false,
    });
    const token = await createClientToken({
      secret: server.credentials.signingSecret,
      user: { id: "survivor" },
      claims: { room },
    });
    const client = new AndromedusClient({
      url: server.url,
      project: server.project,
      publishableKey: server.credentials.publishableKey,
      token,
    });
    try {
      if (phase === "save")
        assert.equal(await client.mutation(ref("camp:act"), { room, action: "0", revision: 0 }), true);
      const snap = await client.query(ref("camp:snapshot"), { room });
      assert.equal(snap.bag.wood, 1);
      assert.equal(snap.world.turn, 1);
    } finally {
      client.dispose();
      await server.close();
    }
  }
} finally {
  await rm(dir, { recursive: true, force: true });
}

assert.equal(acceptPosition({ lap: 4, at: 300 }, { lap: 4, at: 200 }), false);
assert.equal(acceptPosition({ lap: 4, at: 300 }, { lap: 5, at: 0 }), true);
assert.equal(acceptPosition({ lap: 5, at: 0 }, { lap: 4, at: distance }), false);
assert.equal(acceptPosition({ lap: 32767, at: distance }, { lap: 0, at: 0 }), true);

// Delayed samples arrive behind a projected rival. The next frame must not
// rewind, and a long silence must not permit extrapolation without bound.
const shown = { at: 0, lane: 0, time: 0 };
let target = { at: 0, lane: 0, speed: 100 };
let received = 0;
for (let t = 10; t <= 1200; t += 10) {
  if ([50, 100, 260, 270, 280, 400].includes(t)) {
    target = { at: target.at + 300, lane: 12, speed: 100 };
    received = t;
  }
  const prior = shown.at;
  follow(shown, target, received, t);
  assert.ok(shown.at >= prior && shown.at <= target.at + 300);
}
assert.ok(shown.at >= target.at && shown.lane > 11);
console.log("Verified rival motion, lap replay, board conflicts and reconnect, resource contention, rescue and restart.");
