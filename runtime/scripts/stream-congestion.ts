// Synthetic 32-player, 160 s, 30 Hz replay. Isolate the shared socket
// budget from fanout. Model handler entry separately from dispatch after
// project and usage checks. Automatic pongs follow transport progress.
import assert from "node:assert/strict";
import { StreamPacing } from "../../sdk/src/stream-sender";
import { StreamRelay } from "../src/stream-relay";
import { streamHeader, streamUpdate } from "../src/stream";
import { trackBursts } from "./stream-diagnostics.mjs";

function replay(stall: "none" | "transport" | "admission", probes: boolean) {
  const pacing = probes ? new StreamPacing() : undefined;
  const bursts = trackBursts();
  let charged = 0, limits = 0, coalesced = 0, pings = 0;
  let dispatchControlLimits = 0;
  const frame = streamUpdate(streamHeader("auth:stream:replay"), new Uint8Array(16));
  for (let i = 0; i < 32; i++) {
    let receivedAt = 0, dispatchAt = 0, arrival = 0, pongAt = Infinity;
    const socket = {
      send(message: string | Uint8Array) {
        assert.equal(message, "ping");
        pings++;
        pongAt = receivedAt + 120;
      },
    };
    const members = new Set([socket]);
    const record = bursts.sender();
    const options = {
      now: () => dispatchAt,
      members: () => members,
      identity: () => "driver" + i,
      deliver() { throw Error("Unexpected fanout"); },
    };
    const relay = new StreamRelay({ ...options, charge() { charged++; } });
    // Same inputs and dispatch times, but omit the ingress timestamp on
    // an independent bucket to reproduce the previous measurement.
    const control = stall === "admission"
      ? new StreamRelay({ ...options, charge() {} })
      : undefined;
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
      // Hold 16 ticks. Transport stalls delay handler entry and pongs.
      // Admission stalls delay only dispatch, preserving arrival spacing.
      const release = sent >= 120000 ? Math.max(sent, 120531) : sent;
      receivedAt = stall === "transport" ? release : sent;
      pacing?.wrote(socket, sent);
      dispatchAt = stall === "admission" ? release : receivedAt;
      arrival++;
      const outcome = relay.accept(socket, frame, arrival, undefined, receivedAt);
      if (outcome === "limit_exceeded") limits++;
      else assert.equal(outcome, undefined);
      if (control) {
        const result = control.accept(socket, frame, arrival);
        if (result === "limit_exceeded") dispatchControlLimits++;
        else assert.equal(result, undefined);
      }
    }
  }
  const { overBudget } = bursts.report();
  assert.equal(overBudget, 0);
  assert.equal(charged + limits + coalesced, 153600);
  assert.equal(limits, stall === "transport" && !probes ? 32 : 0);
  assert.equal(coalesced, stall === "transport" && probes ? 256 : 0);
  if (stall === "admission") {
    assert.equal(dispatchControlLimits, 32);
    assert.equal(charged, 153600);
  }
  console.log(JSON.stringify({
    stall, probes, overBudget, limits, charged, coalesced, pings,
    ...(stall === "admission" && { dispatchControlLimits }),
  }));
}

for (const stall of ["none", "transport", "admission"] as const)
  for (const probes of [false, true]) replay(stall, probes);
