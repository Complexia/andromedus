import assert from "node:assert/strict";
import test from "node:test";
import { trackJoins, JoinError } from "./stream-join.mjs";

test("join slots wait for complete handshakes and report which stage stalled", () => {
  let now = 0;
  const joins = trackJoins(8, () => now);
  const peers = Array.from({ length: 6 }, () => joins.peer());
  assert.equal(joins.full, true);
  now = 420;
  peers[0].status("connected");
  peers[1].status("connected");
  assert.equal(joins.full, true);
  now = 460;
  peers[0].options.onReady();
  peers[0].options.onReady();
  assert.equal(joins.full, false);
  joins.peer();
  assert.equal(joins.full, true);
  assert.equal(joins.check(600), false);
  now = 600;
  assert.throws(
    () => joins.check(600),
    (err) => {
      assert.ok(err instanceof JoinError);
      assert.deepEqual(err.report, {
        total: 8,
        ready: 1,
        queued: 1,
        connecting: 5,
        awaitingAck: 1,
        maxOpenMs: 420,
        maxAckMs: 40,
        timeouts: 0,
        ackTimeouts: 0,
        closes: {},
        terminal: undefined,
      });
      return true;
    },
  );
});

test("watchdog recovery needs a new handshake, including during calibration", () => {
  let now = 0;
  const joins = trackJoins(1, () => now);
  const p = joins.peer();
  assert.equal(p.options.handshakeTimeoutMs, 5000);
  p.status("connected");
  now += p.options.handshakeTimeoutMs;
  p.error("timeout");
  assert.equal(
    p.options.onClose({ code: 4000, reason: "sensitive" }),
    undefined,
  );
  assert.equal(joins.report().timeouts, 1);
  assert.equal(joins.report().ackTimeouts, 1);
  p.options.onReady();
  assert.equal(joins.check(20800), false);
  p.status("connected");
  p.options.onReady();
  assert.equal(joins.check(20800), true);
  p.options.onClose({ code: 1006 });
  assert.throws(() => joins.check(now), JoinError);
  p.status("connected");
  p.options.onReady();
  assert.equal(joins.check(now), true);
  assert.deepEqual(joins.report().closes, { 4000: 1, 1006: 1 });
  assert.ok(!JSON.stringify(joins.report()).includes("sensitive"));
});

test("permanent handshake failures and rate limits stop additional setup attempts", () => {
  for (const code of [
    "unauthorized",
    "forbidden",
    "invalid",
    "limit_exceeded",
  ]) {
    const joins = trackJoins(32, () => 0);
    const p = joins.peer();
    p.error(code);
    assert.equal(p.options.onClose({ code: 1008 }), "stop");
    assert.throws(() => joins.check(20000), JoinError);
    assert.equal(joins.report().terminal, code);
  }
});

test("a gameplay drop ends only after the replacement subscription is acknowledged", () => {
  let now = 0;
  const joins = trackJoins(1, () => now, 1000);
  const player = joins.peer();
  player.status("connected");
  player.options.onReady();
  now = 1300;
  player.options.onClose({ code: 1006 });
  now = 1350;
  player.options.onClose({ code: 1006 });
  now = 1800;
  player.status("connected");
  const before = joins.interruptions();
  now = 1835;
  player.options.onReady();
  assert.deepEqual(before, [{ code: 1006, atMs: 300 }]);
  assert.deepEqual(joins.interruptions(), [{ code: 1006, atMs: 300, readyMs: 835 }]);
});
