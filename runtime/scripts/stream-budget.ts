// Offline policy experiment. Compare an earned, short-lived extension after
// a stall against the actual relay. Neither mode trusts client timestamps.
import assert from "node:assert/strict";
import { StreamRelay } from "../src/stream-relay";
import { streamHeader, streamUpdate } from "../src/stream";

const ticks = (n: number, hz: number) =>
  Array.from({ length: n }, (_, i) => (i * 1000) / hz);
const stalled = (ms: number) =>
  ticks(90, 30).map((t) => (t < 1000 ? t : Math.max(1000 + ms, t)));
const cases = {
  steady: ticks(300, 30),
  hold400: stalled(400),
  hold700: stalled(700),
  initialFlood: Array<number>(100).fill(0),
  continuousFlood: ticks(600, 120),
  repeatedBursts: [
    0,
    ...Array.from({ length: 10 }, (_, i) =>
      Array<number>(24).fill((i + 1) * 800),
    ).flat(),
  ],
};

function replay(times: number[], adaptive: boolean) {
  let now = 0,
    accepted = 0,
    rejected = 0,
    closed = false;
  const source = {},
    members = new Set([source]);
  const frame = streamUpdate(
    streamHeader("auth:stream:budget"),
    Uint8Array.of(1),
  );
  const relay = new StreamRelay({
    now: () => now,
    members: () => members,
    identity: () => "player",
    charge() {},
    deliver() {},
  });
  let at = 0,
    tokens = 8,
    excess = 0,
    until = -1;
  for (const time of times) {
    now = time;
    const gap = now - at;
    if (now > until) tokens = Math.min(16, tokens);
    if (adaptive && gap >= 500) until = now + 34;
    tokens = Math.min(now <= until ? 24 : 16, tokens + gap * 0.03);
    at = now;
    let outcome;
    if (tokens >= 1) {
      tokens--;
      accepted++;
      excess = Math.max(0, excess - 1);
    } else {
      rejected++;
      closed = ++excess >= 60;
      outcome = closed ? "close" : "limit_exceeded";
    }
    if (!adaptive) assert.equal(relay.accept(source, frame), outcome);
    assert.ok(accepted <= 8 + now * 0.03 + 1e-8);
    if (closed) break;
  }
  return { accepted, rejected, closed };
}

for (const [name, times] of Object.entries(cases)) {
  const current = replay(times, false),
    adaptive = replay(times, true);
  if (name === "steady" || name.endsWith("Flood"))
    assert.deepEqual(adaptive, current);
  console.log(JSON.stringify({ name, current, adaptive }));
}
