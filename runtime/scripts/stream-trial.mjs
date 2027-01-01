// Usable from Node, a browser worker or a page. Each runner gets only its own
// short-lived client tokens. The controller assigns a common UTC start.

import { JoinError, trackJoins } from "./stream-join.mjs";
import { trackSockets, trackBursts, transportHold } from "./stream-diagnostics.mjs";

const sleep = (ms) =>
  new Promise((resolve) => setTimeout(resolve, Math.max(0, Math.round(ms))));
const now = () => performance.timeOrigin + performance.now();
const REQUEST = 0xffffffff,
  RESPONSE = REQUEST - 1;
const round = (n) => Math.round(n * 100) / 100;

export function stats(values) {
  if (!values.length) return null;
  if (values instanceof Float64Array) values.sort();
  else values.sort((a, b) => a - b);
  return [0, 0.5, 0.95, 0.99].map((p) =>
    round(values[Math.floor(p * values.length)]),
  );
}

// Each position can appear at most once per receiver after deduplication.
// Keep the millions of samples in a long run unboxed and sort in place.
function series(capacity) {
  const values = new Float64Array(capacity);
  let length = 0;
  return {
    get length() { return length; },
    push(value) { values[length++] = value; },
    stats() { return stats(values.subarray(0, length)); },
  };
}

// b's clock minus a's clock. Both one-way paths must take nonnegative time.
// Midpoint assumes symmetry. Report the uncertainty even for a fast round trip.
export function clockBounds(forwardMin, reverseMin) {
  if (
    ![forwardMin, reverseMin].every(Number.isFinite) ||
    forwardMin + reverseMin < 0
  )
    return null;
  return {
    offset: (forwardMin - reverseMin) / 2,
    uncertainty: (forwardMin + reverseMin) / 2,
  };
}

export function matrix(seconds = 8) {
  return [2, 8, 32].flatMap((n, i) =>
    [10, 20, 30].flatMap((hz, j) =>
      ((i + j) % 2 ? [true, false] : [false, true]).map((stall) => ({
        n,
        hz,
        seconds,
        stall,
      })),
    ),
  );
}

export async function trial(
  config,
  { n, hz, seconds, stall = false, holdMs = stall ? 400 : 0, exposeHold = false, room, start },
  draw,
) {
  const { AndromedusClient } = await import("../../sdk/dist/client.js");
  const {
    url,
    project,
    publishableKey,
    hub,
    tokens,
    index = 0,
    runners = 1,
  } = config;
  if (
    ![2, 8, 32].includes(n) ||
    ![10, 20, 29, 30].includes(hz) ||
    !Number.isInteger(seconds) ||
    seconds < 3 ||
    seconds > 180 ||
    !Number.isInteger(holdMs) ||
    holdMs < 0 ||
    holdMs > 1000 ||
    (stall && !holdMs) ||
    typeof exposeHold !== "boolean" ||
    (exposeHold && !holdMs) ||
    ![1, 2].includes(runners) ||
    !Number.isInteger(index) ||
    index < 0 ||
    index >= runners ||
    !Number.isFinite(start) ||
    !/^[\w-]{1,64}$/.test(room)
  )
    throw Error("Invalid trial");
  const peers = [],
    sockets = trackSockets(),
    bursts = trackBursts(),
    sdkBursts = trackBursts(),
    joins = trackJoins(n / runners, now, start),
    errors = {};
  const ticks = seconds * hz,
    dt = 1000 / hz;
  const count = n / runners;
  const same = count * ticks * (count - 1), cross = count * ticks * (n - count);
  const schedule = [],
    queue = [],
    local = series(same),
    remote = series(cross),
    gaps = series(same),
    rtt = [],
    pingRtt = [],
    freshness = [],
    render = [],
    age = [],
    correction = [];
  let accepted = 0,
    sdkWrites = 0,
    writes = 0,
    bytes = 0,
    frames = 0,
    duplicate = 0,
    stale = 0,
    held = 0,
    relayLimits = 0,
    compactFrames = 0,
    bindingFrames = 0,
    late = 0,
    invalid = 0;
  let pingTimer, probeSocket;
  let active = true,
    paint = false;
  const begin = now();
  const pending = new Map(),
    latest = new Map();
  // A deterministic test trajectory, in arbitrary world units.
  const position = (tick) => 10 * Math.sin((tick * dt) / 500);
  function paintFrame() {
    paint = false;
    if (!active) return;
    const at = now();
    for (const [driver, p] of pending) {
      draw(driver, position(p.tick));
      render.push(at - p.received);
      age.push(at - p.sent);
      latest.set(driver, p.sent);
    }
    pending.clear();
    if (at < start + seconds * 1000) {
      for (const sent of latest.values()) freshness.push(at - sent);
      paint = true;
      requestAnimationFrame(paintFrame);
    }
  }
  function packet(tick, sent) {
    const data = new Uint8Array(16),
      v = new DataView(data.buffer);
    v.setFloat64(0, sent);
    v.setUint32(8, tick);
    return data;
  }
  class Socket extends WebSocket {
    record = bursts.sender();
    recordSdk = sdkBursts.sender();
    pingAt = [];
    hold = transportHold(start + 1000 + holdMs, now, (frame) => {
      if (this.readyState !== WebSocket.OPEN) return;
      if (typeof frame === "string") super.send(frame);
      else this.write(frame);
    });
    // Distinguish a locally visible queue from delay after WebSocket.send.
    get bufferedAmount() {
      if (exposeHold) {
        const t = now() - start;
        if (t >= 1000 && t < 1000 + holdMs) return super.bufferedAmount + 1;
      }
      return super.bufferedAmount;
    }
    ping() {
      if (this.readyState === WebSocket.OPEN && !this.pingAt.length) {
        this.send("ping");
      }
    }
    constructor(...args) {
      super(...args);
      sockets.watch(this);
      this.addEventListener("close", this.hold.clear, { once: true });
      // Probe just one socket per runner. The hub answers without JS dispatch.
      this.addEventListener("open", () => {
        if (probeSocket?.readyState !== WebSocket.OPEN) probeSocket = this;
      });
      if (!pingTimer)
        pingTimer = setInterval(() => {
          if (now() >= start && now() < start + seconds * 1000)
            probeSocket?.ping();
        }, 1000);
      this.addEventListener("message", ({ data }) => {
        if (data === "pong" && this.pingAt.length) {
          const sent = this.pingAt.shift();
          if (sent >= start) pingRtt.push(now() - sent);
        }
        if (typeof data !== "string" && now() >= start) {
          const kind = new Uint8Array(data.buffer ?? data, data.byteOffset ?? 0, 1)[0];
          if (kind === 0xa3 || kind === 0xa5) compactFrames++;
          if (kind === 0xa4) bindingFrames++;
          bytes += data.byteLength;
          frames++;
        }
      });
    }
    write(frame) {
      const v = new DataView(frame.buffer, frame.byteOffset + 2 + frame[1], 16);
      const at = now(),
        play = v.getUint32(8) < ticks;
      this.record(at, this.bufferedAmount, play);
      if (play) {
        const elapsed = at - v.getFloat64(0);
        queue.push(elapsed);
        v.setFloat32(12, elapsed);
        writes++;
      }
      super.send(frame);
    }
    send(frame) {
      const at = now();
      const holding = at >= start + 1000 && at < start + 1000 + holdMs;
      if (frame === "ping") this.pingAt.push(at);
      if (typeof frame !== "string") {
        const tick = new DataView(
          frame.buffer, frame.byteOffset + 2 + frame[1], 16,
        ).getUint32(8);
        this.recordSdk(at, this.bufferedAmount, tick < ticks);
        if (tick < ticks) sdkWrites++;
        if (holding) held++;
      }
      this.hold.send(frame, holding);
    }
  }
  const transit = series(same),
    crossTransit = series(cross),
    crossGaps = series(cross);
  let result, joinFailure;
  try {
    for (let i = index; i < n; i += runners) {
      while (joins.full) {
        joins.check(start - 400);
        await sleep(20);
      }
      joins.check(start - 400);
      const join = joins.peer();
      if (!tokens[i]) throw Error("Missing player token");
      const client = new AndromedusClient({
        url,
        project,
        publishableKey,
        hub,
        token: tokens[i],
        compactStreams: config.compactStreams,
        streamPings: config.streamPings,
        WebSocket: Socket,
        ...join.options,
      });
      const last = new Map(),
        seen = new Uint8Array(ticks * n);
      const peer = { i, client, last };
      peers.push(peer);
      client.onStatus(join.status);
      client.onError((e) => {
        if (now() < start) join.error(e.code);
        // Only count known relay rejections. Never include error text in logs.
        if (e.code === "limit_exceeded" && e.message === "Stream update rejected: limit_exceeded") {
          relayLimits++;
          const at = now();
          bursts.limit(at);
          sdkBursts.limit(at);
        }
        errors[e.code] = (errors[e.code] || 0) + 1;
      });
      peer.stream = client.stream(room, {
        restricted: true,
        hz,
        onBatch(batch) {
          const received = now();
          for (const { userId, data } of batch) {
            const from = Number(userId.slice(6));
            if (
              data.length !== 16 ||
              !Number.isInteger(from) ||
              from < 0 ||
              from >= n ||
              userId !== "driver" + from
            ) {
              invalid++;
              continue;
            }
            if (from === i) continue;
            const v = new DataView(data.buffer, data.byteOffset, 16);
            const sent = v.getFloat64(0),
              tick = v.getUint32(8);
            if (tick === REQUEST || tick === RESPONSE) {
              if (received < start && tick === REQUEST && from === 0 && i === 1)
                peer.stream.send(packet(RESPONSE, sent));
              if (tick === RESPONSE && from === 1 && i === 0)
                rtt.push(received - sent);
              continue;
            }
            if (tick >= ticks || !Number.isFinite(sent)) {
              invalid++;
              continue;
            }
            const key = from * ticks + tick;
            if (seen[key]) {
              duplicate++;
              continue;
            }
            seen[key] = 1;
            const prev = last.get(from);
            if (prev && tick <= prev.tick) {
              stale++;
              continue;
            }
            const cross = from % runners !== index;
            const delay = received - sent;
            (cross ? remote : local).push(delay);
            (cross ? crossTransit : transit).push(delay - v.getFloat32(12));
            if (!cross && delay > 100) late++;
            if (prev) {
              (cross ? crossGaps : gaps).push(received - prev.received);
              if (draw && i === 0 && !cross) {
                const predicted =
                  position(prev.tick) +
                  0.02 *
                    Math.cos((prev.tick * dt) / 500) *
                    (received - prev.received);
                correction.push(Math.abs(position(tick) - predicted));
              }
            }
            const point = { tick, received, sent };
            last.set(from, point);
            if (draw && i === 0 && !cross) {
              pending.set(from, point);
              if (!paint) {
                paint = true;
                requestAnimationFrame(paintFrame);
              }
            }
          }
        },
      });
    }
    while (!joins.check(start - 400)) await sleep(20);
    const joinMs = round(now() - begin);
    // Calibration uses the actual relay, including the return peer and batching.
    if (index === 0)
      for (const lead of [1800, 1200, 600]) {
        if (now() > start - lead) continue;
        await sleep(start - lead - now());
        peers[0].stream.send(packet(REQUEST, now()));
      }
    // Both runners must still have the full cohort after calibration.
    if (now() < start - 50) await sleep(start - 50 - now());
    joins.check(now());
    if (now() >= start) throw Error("Missed shared start");
    const join = joins.report();
    await Promise.all(
      peers.map(async ({ i, stream }) => {
        for (let tick = 0; tick < ticks; tick++) {
          const due = start + (tick + i / n) * dt;
          await sleep(due - now());
          const sent = now();
          schedule.push(sent - due);
          if (stream.send(packet(tick, sent))) accepted++;
        }
      }),
    );
    await sleep(start + seconds * 1000 + 850 - now());
    let final = 0;
    for (const peer of peers)
      for (const p of peer.last.values()) if (p.tick === ticks - 1) final++;
    const scheduled = peers.length * ticks;
    result = {
      room,
      n,
      hz,
      seconds,
      stall: holdMs > 0,
      holdMs,
      exposeHold,
      index,
      runners,
      start,
      joinMs,
      join,
      interruptions: joins.interruptions(),
      scheduled,
      accepted,
      writes,
      held,
      relayLimits,
      bursts: bursts.report(),
      sdkBursts: sdkBursts.report(),
      streamPings: !!config.streamPings,
      compactFrames,
      bindingFrames,
      rejected: scheduled - accepted,
      unsent: accepted - writes,
      sdkWrites,
      coalescedOrCancelled: accepted - sdkWrites,
      errors,
      expected: scheduled * (n - 1),
      delivered: local.length + remote.length,
      crossCount: remote.length,
      lateLocal: late,
      final,
      duplicate,
      stale,
      invalid,
      bytes,
      frames,
      schedule: stats(schedule),
      queue: stats(queue),
      local: local.stats(),
      remote: remote.stats(),
      transit: transit.stats(),
      crossTransit: crossTransit.stats(),
      gaps: gaps.stats(),
      crossGaps: crossGaps.stats(),
      rtt: stats(rtt),
      pingRtt: stats(pingRtt),
      pingReplies: pingRtt.length,
      freshness: stats(freshness),
      render: stats(render),
      age: stats(age),
      correction: stats(correction),
    };
  } catch (error) {
    if (error instanceof JoinError) joinFailure = error.report;
    throw error;
  } finally {
    active = false;
    clearInterval(pingTimer);
    const close = await sockets.drain(() => {
      for (const p of peers) p.client.dispose();
    });
    if (result) result.close = close;
    if (joinFailure) joinFailure.close = close;
  }
  return result;
}

// Correct the two directions with opposite signs. The mean of their p95s
// cancels constant clock skew but is not a pooled percentile.
export function compare(a, b) {
  // Older results only recorded the fixed 400 ms stall flag.
  const hold = (row) => row.holdMs ?? (row.stall ? 400 : 0);
  if (
    a.index !== 0 ||
    b.index !== 1 ||
    a.runners !== 2 ||
    b.runners !== 2 ||
    hold(a) !== hold(b) ||
    !!a.exposeHold !== !!b.exposeHold ||
    !!a.streamPings !== !!b.streamPings ||
    ["room", "n", "hz", "seconds", "start", "stall"].some(
      (k) => a[k] !== b[k],
    ) ||
    !a.remote ||
    !b.remote
  )
    throw Error("Missing cross-device samples or mismatched trial");
  const clock = clockBounds(b.crossTransit[0], a.crossTransit[0]);
  if (!clock) throw Error("Clock offset changed or inconsistent samples");
  const delivery = a.delivered + b.delivered,
    sent = a.writes + b.writes,
    cross = a.crossCount + b.crossCount,
    expectedCross = (a.scheduled + b.scheduled) * (a.n / 2),
    expected = a.expected + b.expected;
  return {
    room: a.room,
    start: a.start,
    n: a.n,
    hz: a.hz,
    seconds: a.seconds,
    stall: a.stall,
    holdMs: hold(a),
    exposeHold: !!a.exposeHold,
    streamPings: !!a.streamPings,
    offsetMs: round(clock.offset),
    uncertaintyMs: round(clock.uncertainty),
    forwardP95: round(b.remote[2] - clock.offset),
    reverseP95: round(a.remote[2] + clock.offset),
    meanDirectionalP95: round((a.remote[2] + b.remote[2]) / 2),
    meanWireP95: round((a.crossTransit[2] + b.crossTransit[2]) / 2),
    scheduled: a.scheduled + b.scheduled,
    accepted: a.accepted + b.accepted,
    writes: sent,
    delivered: delivery,
    deliveryPct: round((delivery * 100) / expected),
    crossDelivered: cross,
    crossDeliveryPct: round((cross * 100) / expectedCross),
    afterWriteGap: sent * (a.n - 1) - delivery,
    final: a.final + b.final,
    expectedFinal: a.n * (a.n - 1),
    errors: [a.errors, b.errors],
    duplicate: a.duplicate + b.duplicate,
    stale: a.stale + b.stale,
    invalid: a.invalid + b.invalid,
  };
}
