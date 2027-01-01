// Deterministic, ordered per-socket replay. Inject the same network jitter
// and occasional late timer turns into each revision. No wall-clock sleeps.
import { StreamRelay } from "../src/stream-relay";
import { streamHeader, streamUpdate, readStreamBatch } from "../src/stream";
function simulate(n: number, hz: number) {
  const peers = Array.from({ length: n }, (_, i) => ({
    id: "driver" + i,
    i,
    last: 0,
  }));
  const members = new Set(peers);
  const header = streamHeader("auth:stream:race");
  const seconds = 45;
  let seed = 457452;
  const random = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  const events = [];
  for (let i = 0; i < hz * seconds; i++)
    for (const p of peers) {
      const sent = ((i + p.i / n) * 1000) / hz;
      const lag = random() * 38 + (random() < 0.12 ? random() * 90 : 0);
      const at = (p.last = Math.max(p.last, sent + lag));
      const data = new Uint8Array(16);
      const view = new DataView(data.buffer);
      view.setFloat64(0, sent);
      view.setFloat64(8, at);
      events.push({ p, at, frame: streamUpdate(header, data) });
    }
  let now = 0,
    charged = 0,
    frames = 0,
    bytes = 0;
  let timer: { at: number; run: () => void } | undefined;
  const dict = { epoch: 0, ids: [] as string[] };
  const latest: number[] = [],
    latency: number[] = [],
    wait: number[] = [],
    freshness: number[] = [];
  const last = new Map<string, number>();
  const relay = new StreamRelay<(typeof peers)[number]>({
    now: () => now,
    identity: (p) => p.id,
    members: () => members,
    charge() {
      charged++;
    },
    schedule(run, ms) {
      if (timer) throw Error("overlapping timers");
      const due = now + ms;
      // Every 640 ms timer callbacks are delayed for 25 ms.
      timer = { run, at: due % 640 < 25 ? due + 25 - (due % 640) : due };
    },
    deliver(p, batch) {
      if (p !== peers[0]) return;
      frames++;
      bytes += batch.length;
      const decoded = readStreamBatch(batch, () => dict)!;
      for (const list of [decoded.previous ?? [], decoded.samples])
        for (const { userId, data } of list) {
          const atLatest = list === decoded.samples;
          if (userId === p.id) continue;
          const view = new DataView(data.buffer, data.byteOffset, data.length);
          const sent = view.getFloat64(0);
          const prev = last.get(userId);
          if (prev !== undefined) {
            if (sent <= prev) throw Error("stale or duplicate");
            freshness.push(now - prev);
          }
          last.set(userId, sent);
          if (atLatest) latest.push(now - sent);
          latency.push(now - sent);
          wait.push(now - view.getFloat64(8));
        }
    },
  });
  for (const peer of peers)
    relay.negotiate(
      peer,
      "auth:stream:race",
      2,
      !process.argv.includes("--legacy"),
    );
  function drain(to: number) {
    while (timer && timer.at <= to) {
      const task = timer;
      timer = undefined;
      now = task.at;
      task.run();
    }
  }
  for (const e of events.sort((a, b) => a.at - b.at)) {
    drain(e.at);
    now = e.at;
    const error = relay.accept(e.p, e.frame);
    if (error) throw Error(error);
  }
  drain(Infinity);
  if (charged !== events.length) throw Error("metering mismatch");
  const pct = (a: number[], p: number) =>
    +a.sort((a, b) => a - b)[Math.floor(p * a.length)]!.toFixed(2);
  return {
    n,
    hz,
    delivery: +((100 * latency.length) / (seconds * hz * (n - 1))).toFixed(2),
    p95: pct(latency, 0.95),
    p99: pct(latency, 0.99),
    latest99: pct(latest, 0.99),
    queue99: pct(wait, 0.99),
    age99: pct(freshness, 0.99),
    fps: +(frames / seconds).toFixed(1),
    bytes,
  };
}
for (const n of [8, 32])
  for (const hz of [10, 20, 30]) console.log(JSON.stringify(simulate(n, hz)));
