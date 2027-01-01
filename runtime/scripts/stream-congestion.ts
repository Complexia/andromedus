// Synthetic 32-player, 160 s, 30 Hz replay. Isolate the shared socket
// budget from fanout. A stalled handler can look like transport congestion
// to the limiter even though automatic pongs are still coming back.
import assert from "node:assert/strict";
import { StreamPacing } from "../../sdk/src/stream-sender";
import { StreamRelay } from "../src/stream-relay";
import { streamHeader, streamUpdate } from "../src/stream";
import { trackBursts } from "./stream-diagnostics.mjs";

function replay(stall: "none" | "transport" | "admission", probes: boolean) {
  const pacing = probes ? new StreamPacing() : undefined;
  const bursts = trackBursts();
  let now = 0, charged = 0, limits = 0, coalesced = 0, pings = 0;
  const frame = streamUpdate(streamHeader("auth:stream:replay"), new Uint8Array(16));
  for (let i = 0; i < 32; i++) {
    let pongAt = Infinity;
    const socket = {
      send(message: string | Uint8Array) {
        assert.equal(message, "ping");
        pings++;
        pongAt = now + 120;
      },
    };
    const members = new Set([socket]);
    const record = bursts.sender();
    const relay = new StreamRelay({
      now: () => now,
      members: () => members,
      identity: () => "driver" + i,
      charge() { charged++; },
      deliver() { throw Error("Unexpected fanout"); },
    });
    for (let tick = 0; tick < 160 * 30; tick++) {
      const sent = Math.round(tick * 1000 / 30);
      if (sent >= pongAt) {
        pacing?.pong(socket);
        pongAt = Infinity;
      }
      if (pacing?.blocked(socket, sent)) {
        coalesced++;
        continue;
      }
      record(sent, 0, true);
      // Delay 16 ticks. The next arrives ~2 ms later on a depleted bucket.
      const release = sent >= 120000 ? Math.max(sent, 120531) : sent;
      now = stall === "transport" ? release : sent;
      pacing?.wrote(socket, sent);
      if (stall === "admission") now = release;
      const outcome = relay.accept(socket, frame);
      if (outcome === "limit_exceeded") limits++;
      else assert.equal(outcome, undefined);
    }
  }
  const { overBudget } = bursts.report();
  assert.equal(overBudget, 0);
  assert.equal(charged + limits + coalesced, 153600);
  assert.equal(limits, stall === "none" || (stall === "transport" && probes) ? 0 : 32);
  if (stall !== "transport" || !probes) assert.equal(coalesced, 0);
  console.log(JSON.stringify({ stall, probes, overBudget, limits, charged, coalesced, pings }));
}

for (const stall of ["none", "transport", "admission"] as const)
  for (const probes of [false, true]) replay(stall, probes);
