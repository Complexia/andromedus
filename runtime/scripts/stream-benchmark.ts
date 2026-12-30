import { StreamRelay } from "../src/stream-relay";
import { streamHeader, streamUpdate, readStreamBatch } from "../src/stream";

// Simulate ten seconds. Count application bytes and sends before WebSocket
// framing, compression or TLS. No network or provider timings.
function simulate(players: number, hz: number, staggered: boolean) {
  const room = new Set(Array.from({ length: players }, (_, i) => ({ id: "driver" + i })));
  const header = streamHeader("auth:stream:race");
  let now = 0, frames = 0, bytes = 0, delivered = 0, charged = 0;
  let deadline = Infinity;
  let flush: () => void;
  const relay = new StreamRelay<{ id: string }>({
    now: () => now,
    members: () => room,
    identity: player => player.id,
    schedule: (run, delay) => { deadline = now + delay; flush = run; },
    charge: () => { charged++; },
    deliver: (target, batch) => {
      frames++;
      bytes += batch.byteLength;
      for (const sample of readStreamBatch(batch)!.samples) {
        if (sample.userId !== target.id) delivered++;
      }
    },
  });
  for (let tick = 0; tick < hz * 10; tick++) {
    const frame = streamUpdate(header, new Uint8Array(new Float32Array([tick, 35, 70, 1.34]).buffer));
    let index = 0;
    for (const peer of room) {
      now = (tick + (staggered ? index++ / players : 0)) * 1000 / hz;
      if (now >= deadline) {
        flush!();
        deadline = Infinity;
      }
      const error = relay.accept(peer, frame);
      if (error) throw Error(error);
    }
  }
  flush!();
  if (delivered !== charged * (players - 1)) throw Error("lost samples");
  return { players, hz, staggered, inputs: charged, frames, bytesPerPlayer: bytes / players };
}
for (const n of [2, 8, 16, 32]) for (const hz of [5, 10, 20, 30]) {
  for (const staggered of [false, true]) console.log(JSON.stringify(simulate(n, hz, staggered)));
}
