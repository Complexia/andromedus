// Accelerated in-process practice. Count useful inputs, not the extra signing
// and confirmation packets. This measures SDK work, not transport or hosting.
import assert from "node:assert/strict";
import { createDirectSession } from "andromedus/sessions";
import { paint } from "./andromedus/direct-rules.mjs";

const playerHours = Number(process.argv[2] ?? 1);
assert.ok(Number.isSafeInteger(playerHours) && playerHours >= 1 && playerHours <= 1000,
  "Supply 1 to 1000 simulated player-hours at 10 edits/s");
const players = ["alice", "bob"];
const [a, b] = players.map(actor => createDirectSession(paint, {
  room: "practice", players, actor, ephemeral: true,
}));
const ticks = playerHours * 3600 * 10 / 2;
let bytes = 0, frames = 0, sealPairs = 0;
function cross(x, y) {
  // The fixture uses ASCII strings only.
  frames += 2;
  bytes += x.length + y.length;
  a.receive(y);
  b.receive(x);
}
const started = performance.now();
let peak = 0;
for (let i = 0; i < ticks; i++) {
  const cell = i % 64;
  // Cross simultaneous edits, with a conflict on one in four ticks.
  cross(a.push(cell), b.push(64 + (i % 4 === 0 ? cell : (cell + 17) % 64)));
  if (a.needsSeal || b.needsSeal) {
    cross(a.seal(), b.seal());
    sealPairs++;
  }
  if (i % 18000 === 17999) {
    peak = Math.max(peak, process.memoryUsage().heapUsed);
    assert.deepEqual(a.state, b.state);
    if ((i + 1) % 1800000 === 0) console.log("Verified player-hours", (i + 1) / 18000);
  }
}
cross(a.push(128), b.push(128));
cross(a.seal(), b.seal());
assert.ok(a.sealed && b.sealed);
assert.deepEqual(a.state, b.state);
console.log({ playerHours, edits: ticks * 2, frames, bytes, sealPairs,
  sampledHeapMiB: Math.ceil(peak / 1048576), elapsedMs: Math.round(performance.now() - started) });
