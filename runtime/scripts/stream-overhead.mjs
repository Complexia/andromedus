// Run with a trusted baseline relay source. Use the same compiler and codec.
import { build } from "esbuild";
import { fileURLToPath } from "node:url";
import { readFileSync } from "node:fs";
import { deepStrictEqual } from "node:assert";
import { streamHeader, streamUpdate } from "../../sdk/dist/stream.js";
const baseline = process.argv[2];
if (!baseline) throw Error("Supply a trusted baseline stream-relay.ts file");
async function compile(file) {
  const out = await build({
    stdin: {
      contents: readFileSync(file, "utf8"),
      loader: "ts",
      resolveDir: fileURLToPath(new URL("../src/", import.meta.url)),
    },
    bundle: true,
    format: "esm",
    write: false,
  });
  const source = out.outputFiles[0].text;
  return (
    await import(
      "data:text/javascript;base64," + Buffer.from(source).toString("base64")
    )
  ).StreamRelay;
}
const old = await compile(baseline),
  newer = await compile(
    fileURLToPath(new URL("../src/stream-relay.ts", import.meta.url)),
  );
let seed = 457452;
const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
const members = new Set(
  Array.from({ length: 32 }, (_, i) => ({ id: "driver" + i, i, at: 0 })),
);
const header = streamHeader("auth:stream:race"),
  events = [];
for (let t = 0; t < 1350; t++)
  for (const peer of members) {
    peer.at = Math.max(
      peer.at,
      ((t + peer.i / 32) * 1000) / 30 +
        rand() * 38 +
        (rand() < 0.09 ? rand() * 55 : 0),
    );
    events.push({
      peer,
      at: peer.at,
      frame: streamUpdate(header, new Uint8Array(16)),
    });
  }
events.sort((a, b) => a.at - b.at);
function run(Relay, compact = false) {
  let now = 0,
    timer,
    charged = 0,
    frames = 0,
    bytes = 0,
    timers = 0;
  const relay = new Relay({
    now: () => now,
    members: () => members,
    identity: (p) => p.id,
    charge: () => charged++,
    schedule: (fn, ms) => {
      timers++;
      timer = { fn, at: now + ms };
    },
    deliver: (p, b) => {
      bytes += b.length;
      frames++;
    },
  });
  if (compact)
    for (const member of members)
      relay.negotiate(member, "auth:stream:race", 2);
  function drain(to) {
    while (timer && timer.at <= to) {
      now = timer.at;
      const f = timer.fn;
      timer = null;
      f();
    }
  }
  const begin = process.cpuUsage();
  let i = 0;
  for (const { at, peer, frame } of events) {
    drain(at);
    now = at;
    if (relay.accept(peer, frame, ++i)) throw Error();
  }
  drain(Infinity);
  const cpu = process.cpuUsage(begin);
  return { charged, frames, bytes, timers, ms: (cpu.user + cpu.system) / 1000 };
}
const sets = [[], [], []];
let compactBytes;
let expected;
for (let k = 0; k < 52; k++)
  for (let i of k % 2 ? [2, 1, 0] : [0, 1, 2]) {
    const { ms, ...counts } = run(i ? newer : old, i === 2);
    expected ??= counts;
    if (i === 2) {
      compactBytes ??= counts.bytes;
      deepStrictEqual(counts, { ...expected, bytes: compactBytes });
    } else deepStrictEqual(counts, expected);
    if (k >= 10) sets[i].push(ms);
  }
console.log(
  JSON.stringify({
    counts: expected,
    compactBytes,
    cpuMs: sets.map((s) => s.sort((a, b) => a - b)),
    order: ["baseline", "legacy", "compact"],
  }),
);
