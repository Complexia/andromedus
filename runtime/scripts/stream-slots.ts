// Deterministic 45-second replay. Simulated time includes upstream jitter
// and relay wait, not downstream transport, client decode or rendering.
import assert from "node:assert/strict";
import { StreamRelay } from "../src/stream-relay";
import {
  readStreamBatch,
  streamHeader,
  streamUpdate,
  type StreamDictionary,
} from "../src/stream";
import { sampleStreamValue } from "../../sdk/src/stream-motion";

const topic = "auth:stream:locked:p2",
  header = streamHeader(topic);
type Peer = { id: string; slot: number; last: number; dict: StreamDictionary };
function trace(n: number, hz: number) {
  let seed = 457452;
  const random = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  const last = new Float64Array(n);
  const events = [];
  for (let t = 0; t < 45 * hz; t++)
    for (let i = 0; i < n; i++) {
      const sent = ((t + i / n) * 1000) / hz;
      const data = new Uint8Array(16);
      const view = new DataView(data.buffer);
      view.setFloat64(0, sent);
      view.setUint32(8, t);
      view.setUint32(12, i);
      last[i] = Math.max(
        last[i]!,
        sent + random() * 38 + (random() < 0.09 ? random() * 55 : 0),
      );
      events.push({ at: last[i]!, i, sent, frame: streamUpdate(header, data) });
    }
  return events.sort((a, b) => a.at - b.at);
}

function replay(
  n: number,
  hz: number,
  events: ReturnType<typeof trace>,
  mode: "legacy" | "slots" | "mixed" | "deadline",
  long = false,
  churn = false,
) {
  const peer = (slot: number, generation = 0): Peer => ({
    id: ("driver" + slot + (generation ? "-" + generation : "")).padEnd(
      long ? 64 : 0,
      "x",
    ),
    slot,
    last: -1,
    dict: { epoch: 0, ids: [] },
  });
  const peers = Array.from({ length: n }, (_, i) => peer(i));
  const members = new Set(peers);
  const ages: number[] = [],
    gaps: number[] = [],
    corrections: number[] = [],
    held: number[] = [];
  const previous = new Map<
    number,
    { at: number; sent: number; prior?: number }
  >();
  const due = new Map<number, number>();
  let now = 0,
    timer: (() => void) | undefined,
    deadline = Infinity,
    frames = 0,
    bytes = 0,
    charged = 0,
    delivered = 0,
    timers = 0,
    binding = 0;
  const trajectory = (ms: number) => 10 * Math.sin(ms / 500);
  const relay = new StreamRelay<Peer>({
    now: () => now,
    members: () => members,
    identity: (p) => p.id,
    charge: () => charged++,
    schedule(fn, ms) {
      timers++;
      timer = fn;
      // Experimental deadline. Keep the relay's cadence/size window, but
      // shorten it when a carried update has already used part of its budget.
      deadline = now + ms;
      if (mode === "deadline")
        for (const at of due.values())
          deadline = Math.min(deadline, Math.max(now + 2, at + ms));
    },
    deliver(target, batch) {
      frames++;
      bytes += batch.length;
      if (batch[0] === 0xa4) binding++;
      const samples = readStreamBatch(batch, () => target.dict)!.samples;
      for (const sample of samples) {
        const v = new DataView(sample.data.buffer, sample.data.byteOffset);
        const i = v.getUint32(12),
          sent = v.getFloat64(0);
        assert.equal(sample.userId, peers[i]!.id);
        if (i === target.slot) continue;
        delivered++;
        // Measure each source once per dispatch, on its next neighbor.
        if (target.slot !== (i + 1) % n) continue;
        const tick = v.getUint32(8);
        assert(tick > peers[i]!.last);
        peers[i]!.last = tick;
        const p = previous.get(i);
        if (p) {
          gaps.push(now - p.at);
          if (p.prior !== undefined) {
            const before = { timeMs: p.prior, value: trajectory(p.prior) };
            const actual = trajectory(sent),
              latest = { timeMs: p.sent, value: trajectory(p.sent) };
            held.push(Math.abs(actual - latest.value));
            corrections.push(
              Math.abs(actual - sampleStreamValue(before, latest, sent, 50)),
            );
          }
        }
        ages.push(now - sent);
        previous.set(i, { at: now, sent, prior: p?.sent });
        if (sent === latestSent[i]) due.delete(i);
      }
    },
  });
  const latestSent = new Float64Array(n);
  const join = (p: Peer) =>
    relay.negotiate(
      p,
      topic,
      mode === "slots" || (mode === "mixed" && p.slot % 2) ? 2 : 1,
    );
  peers.forEach(join);
  function drain(until: number) {
    while (timer && deadline <= until) {
      now = deadline;
      const f = timer;
      timer = undefined;
      f();
    }
  }
  let generation = 0;
  for (const e of events) {
    drain(e.at);
    now = e.at;
    if (churn && now >= (generation + 1) * 5000 && generation < 8) {
      const i = generation % n,
        old = peers[i]!;
      relay.reset(old, members, true);
      members.delete(old);
      previous.delete(i);
      due.delete(i);
      members.add((peers[i] = peer(i, ++generation)));
      join(peers[i]!);
    }
    due.set(e.i, e.at);
    latestSent[e.i] = e.sent;
    assert.equal(relay.accept(peers[e.i]!, e.frame), undefined);
  }
  drain(Infinity);
  const p95 = (v: number[]) =>
    +v.sort((a, b) => a - b)[Math.floor(v.length * 0.95)]!.toFixed(3);
  assert(peers.every((p) => p.last === 45 * hz - 1));
  return {
    n,
    hz,
    mode,
    long,
    churn,
    charged,
    delivered,
    frames,
    timers,
    bytes,
    binding,
    delivery: +((100 * delivered) / (events.length * (n - 1))).toFixed(2),
    age95: p95(ages),
    gap95: p95(gaps),
    hold95: p95(held),
    predict95: p95(corrections),
  };
}
for (const n of [2, 8, 32])
  for (const hz of [10, 20, 30]) {
    const events = trace(n, hz);
    const base = replay(n, hz, events, "legacy");
    console.log(JSON.stringify(base));
    for (const mode of ["slots", "mixed", "deadline"] as const) {
      const test = replay(n, hz, events, mode);
      if (mode !== "deadline")
        for (const k of [
          "charged",
          "delivered",
          "frames",
          "timers",
          "age95",
          "gap95",
        ] as const)
          assert.equal(test[k], base[k]);
      console.log(JSON.stringify(test));
    }
    if (n === 32 && hz === 30)
      for (const long of [false, true])
        for (const mode of ["legacy", "slots", "mixed"] as const)
          console.log(JSON.stringify(replay(n, hz, events, mode, long, true)));
  }
