import assert from "node:assert/strict";
import { replay } from "./physics.mjs";

const inputs = "110002110010".repeat(403).slice(0, 4829);
const expected = { course: "circuit-v1", ticks: 4829, elapsedMs: 40242 };
assert.deepEqual(replay(inputs), expected);
for (const invalid of ["", inputs.slice(0, -1), inputs + "1", "x" + inputs, "0".repeat(14401)]) {
  assert.equal(replay(invalid), null);
}

// Measure local process CPU, excluding module load. This is a sizing aid.
// A hosted cold invocation also pays initialization and handler overhead.
const start = process.cpuUsage();
for (let i = 0; i < 1000; i++) replay(inputs);
const { user, system } = process.cpuUsage(start);
console.log({ ...expected, meanLocalCpuMs: (user + system) / 1_000_000 });
