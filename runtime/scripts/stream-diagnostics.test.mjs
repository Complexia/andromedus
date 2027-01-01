import assert from "node:assert/strict";
import test from "node:test";
import { trackBursts, trackSockets, transportHold } from "./stream-diagnostics.mjs";

function socket(tracker) {
  const target = new EventTarget();
  tracker.watch(target);
  return (code = 1000) =>
    target.dispatchEvent(
      Object.assign(new Event("close"), { code, wasClean: code === 1000 }),
    );
}

test("drain observes retries and waits for the slowest close after disposing the whole group", async () => {
  const tracker = trackSockets();
  socket(tracker)(1006);
  const first = socket(tracker),
    last = socket(tracker);
  let finished = false;
  const closing = tracker.drain(() => {
    first();
    setTimeout(() => {
      last();
      finished = true;
    }, 5);
  });
  const { waitMs, ...report } = await closing;
  assert.ok(finished);
  assert.deepEqual(report, {
    sockets: 3,
    codes: { 1000: 2, 1006: 1 },
    unclean: 1,
    timedOut: 0,
  });
});

test("the deadline snapshots missing closes even if events arrive later", async () => {
  const tracker = trackSockets();
  const one = socket(tracker),
    two = socket(tracker);
  const report = await tracker.drain(() => {}, 1);
  one();
  two();
  assert.equal(report.timedOut, 2);
  assert.deepEqual(report.codes, {});
});

test("write budget follows each socket and calibration without counting probes as gameplay", () => {
  const bursts = trackBursts();
  const a = bursts.sender(),
    b = bursts.sender();
  a(0, 0, false);
  for (let i = 0; i < 8; i++) {
    a(1, 4, true);
    b(1, 0, true);
  }
  assert.equal(bursts.report().overBudget, 1);
  for (let i = 0; i < 17; i++) a(1001, 8, true);
  bursts.limit(2100);
  assert.deepEqual(bursts.report(), {
    writes: { 0: 16, 1: 17 },
    limitReplies: { 2: 1 },
    overBudget: 2,
    maxBufferedBytes: 8,
    maxGapMs: 1000,
  });
});

test("steady 30 Hz senders stay within budget and a 700 ms flush exceeds the cap", () => {
  const bursts = trackBursts();
  const write = bursts.sender();
  for (let i = 0; i < 300; i++) write((i * 1000) / 30, 0, true);
  assert.equal(bursts.report().overBudget, 0);
  for (let i = 0; i < 22; i++) write(10700, 0, true);
  assert.equal(bursts.report().overBudget, 6);
});

test("an ordered transport hold releases pings without requiring another write", async () => {
  const frames = [];
  const hold = transportHold(5, () => 0, (frame) => frames.push(frame));
  const frame = Uint8Array.of(1);
  hold.send(frame, true);
  frame.fill(2);
  hold.send("ping", true);
  assert.deepEqual(frames, []);
  await new Promise((resolve) => setTimeout(resolve, 25));
  assert.deepEqual(frames, [Uint8Array.of(1), "ping"]);
  hold.send("cancelled", true);
  hold.clear();
  hold.send("last", false);
  assert.deepEqual(frames, [Uint8Array.of(1), "ping", "last"]);
});
