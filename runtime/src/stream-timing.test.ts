import { expect, test } from "bun:test";
import { streamTimer } from "./stream-timing";
import { StreamRelay } from "./stream-relay";
import { streamHeader, streamUpdate } from "./stream";

test("timing is operator opt-in, sampled and limited to stage durations and outcomes", () => {
  for (const period of [undefined, "", "true", "15", "-10", "Infinity", "16.2"])
    expect(streamTimer(period)).toBeUndefined();
  let t = 0;
  const rows: unknown[] = [];
  const skip = streamTimer(
    "16",
    () => ++t,
    (r) => rows.push(r),
    () => 0.1,
  )!;
  expect(skip()).toBeUndefined();
  expect(t).toBe(0);
  const sample = streamTimer(
    "16",
    () => t,
    (r) => rows.push(r),
    () => 0,
  )!;
  const point = sample()!;
  t = 2;
  point.context();
  t = 5;
  point.admitted();
  t = 6;
  point.queued();
  t = 22;
  point.finish("fanout", 19, 20);
  point.finish("rejected");
  expect(rows).toEqual([
    {
      event: "stream_timing",
      outcome: "fanout",
      totalMs: 22,
      contextMs: 2,
      admissionMs: 3,
      relayMs: 1,
      batchMs: 13,
      encodeMs: 1,
      fanoutMs: 2,
    },
  ]);
  const broken = streamTimer(
    "16",
    () => 0,
    () => {
      throw Error("logging unavailable");
    },
    () => 0,
  )!;
  expect(() => broken()!.finish("replaced")).not.toThrow();
});

test("sampled relay follows the position across replacement, delayed drains and access changes", () => {
  const a = { id: "a" },
    b = { id: "b" };
  const members = new Set([a, b]);
  const queue: Array<() => void> = [];
  let now = 0,
    charges = 0;
  const records: string[] = [];
  const relay = new StreamRelay<typeof a>({
    now: () => now,
    members: () => members,
    identity: (p) => p.id,
    charge: () => {
      charges++;
    },
    deliver() {},
    schedule: (run) => queue.push(run),
  });
  const frame = streamUpdate(
    streamHeader("auth:stream:test"),
    Uint8Array.of(1),
  );
  const send = (id: string) => {
    const sample = streamTimer(
      "16",
      undefined,
      (row) => records.push(id + " " + row.outcome),
      () => 0,
    )!;
    expect(relay.accept(a, frame, undefined, sample())).toBeUndefined();
  };
  send("first");
  send("second");
  queue.shift()!();
  expect(records).toEqual(["first replaced", "second fanout"]);
  for (let i = 1; i <= 17; i++) {
    now = i * 34;
    relay.accept(a, frame);
    relay.accept(b, frame);
    queue.shift()!();
  }
  send("old");
  send("middle");
  send("recent");
  queue.shift()!();
  b.id = "other";
  a.id = "new";
  queue.shift()!();
  expect(records.slice(2)).toEqual([
    "old replaced",
    "middle fanout",
    "recent discarded",
  ]);
  send("late");
  send("fresh");
  now += 21;
  queue.shift()!();
  expect(records.slice(-2)).toEqual(["late stale", "fresh fanout"]);
  expect(charges).toBe(41);
  expect(queue).toHaveLength(0);
});
