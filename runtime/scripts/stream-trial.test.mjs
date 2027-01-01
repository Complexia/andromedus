import assert from "node:assert/strict";
import test from "node:test";
import { clockBounds, compare, stats, matrix } from "./stream-trial.mjs";
test("clock bounds include asymmetric delay without requiring synchronized hosts", () => {
  // B ahead by 40ms, transit 12 and 22ms respectively.
  const c = clockBounds(52, -18);
  assert.deepEqual(c, { offset: 35, uncertainty: 17 });
  assert.equal(clockBounds(-90, 70), null);
  assert.equal(clockBounds(null, 70), null);
});
test("paired trials keep separate clock correction, client loss and post-write gaps", () => {
  const a = {
    room: "trial",
    n: 2,
    index: 0,
    runners: 2,
    seconds: 4,
    hz: 10,
    start: 10,
    stall: false,
    scheduled: 40,
    accepted: 40,
    writes: 39,
    expected: 40,
    delivered: 37,
    crossCount: 37,
    remote: [-15, -10, 10, 40],
    crossTransit: [-18, -10, 8, 38],
    errors: {},
    duplicate: 0,
    stale: 0,
    invalid: 0,
    final: 1,
  };
  const b = {
    ...a,
    index: 1,
    remote: [55, 60, 70, 100],
    crossTransit: [52, 58, 66, 96],
  };
  const result = compare(a, b);
  assert.equal(result.forwardP95, 35);
  assert.equal(result.reverseP95, 45);
  assert.equal(result.meanDirectionalP95, 40);
  assert.equal(result.afterWriteGap, 4);
  assert.equal(result.deliveryPct, 92.5);
  assert.equal(result.crossDelivered, 74);
  assert.equal(result.crossDeliveryPct, 92.5);
  assert.throws(() => compare(a, { ...b, start: 11 }));
  assert.throws(() => compare(a, { ...b, remote: null }));
  const stalled = { ...a, stall: true };
  assert.equal(compare(stalled, { ...b, stall: true, holdMs: 400 }).holdMs, 400);
  assert.throws(() => compare(stalled, { ...b, stall: true, holdMs: 700 }));
  assert.throws(() => compare(stalled, { ...b, stall: true, exposeHold: true }));
  assert.throws(() => compare(a, { ...b, streamPings: true }));
});
test("matrix alternates order and covers all combinations", () => {
  const rows = matrix();
  assert.equal(rows.length, 18);
  assert.equal(
    new Set(rows.map((x) => [x.n, x.hz, x.stall].join("-"))).size,
    18,
  );
  assert.equal(rows[0].stall, false);
  assert.equal(rows[2].stall, true);
  assert.equal(stats([]), null);
  assert.deepEqual(stats([3, 4, 2, 1]), [1, 3, 4, 4]);
  assert.deepEqual(stats(Float64Array.of(3, 40, -2, 1)), [-2, 3, 40, 40]);
});
