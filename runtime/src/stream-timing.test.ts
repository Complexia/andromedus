import { expect, test } from "bun:test";
import { scopedStreamTimer, streamTimer } from "./stream-timing";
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
  expect(skip({})).toBeUndefined();
  expect(t).toBe(1);
  t = 0;
  const sample = streamTimer(
    "16",
    () => t,
    (r) => rows.push(r),
    () => 0,
  )!;
  const point = sample({})!;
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
      ingressRun: 1,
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
  expect(() => broken({})!.finish("replaced")).not.toThrow();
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
    expect(relay.accept(a, frame, undefined, sample(a))).toBeUndefined();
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
  now += 170;
  send("old");
  send("middle");
  send("recent");
  queue.shift()!();
  expect(records.slice(2)).toEqual([
    "old replaced",
    "middle replaced",
    "recent fanout",
  ]);
  now += 70;
  send("pair");
  send("carried");
  queue.shift()!();
  b.id = "other";
  a.id = "new";
  queue.shift()!();
  expect(records.slice(-2)).toEqual(["pair fanout", "carried discarded"]);
  send("late");
  send("fresh");
  now += 21;
  queue.shift()!();
  expect(records.slice(-2)).toEqual(["late stale", "fresh fanout"]);
  expect(charges).toBe(43);
  expect(queue).toHaveLength(0);
});

test("sampled ingress includes intervening unsampled events per socket and preserves pre-admission timing", () => {
  let t = 0,
    enabled = false;
  const rows: unknown[] = [];
  const sample = streamTimer(
    "16",
    () => t,
    (r) => rows.push(r),
    () => (enabled ? 0 : 1),
  )!;
  const a = {},
    b = {};
  sample(a);
  t = 700;
  sample(a);
  t = 702;
  sample(b);
  enabled = true;
  t = 704;
  const point = sample(a)!;
  t = 707;
  sample(a);
  point.context();
  t = 726;
  point.admitted();
  point.finish("rate_limited");
  point.finish("rejected");
  expect(rows).toEqual([
    {
      event: "stream_timing",
      outcome: "rate_limited",
      ingressGapMs: 4,
      ingressRun: 2,
      precedingGapMs: 700,
      contextMs: 3,
      admissionMs: 19,
      totalMs: 22,
    },
  ]);
});

test("rate rejections report the actual spacing of relay checks after asynchronous admission", () => {
  const a = {},
    b = {};
  const members = new Set([a, b]);
  const rows: unknown[] = [];
  let t = 0;
  const sample = streamTimer(
    "16",
    () => t,
    (r) => rows.push(r),
    () => 0,
  )!;
  const relay = new StreamRelay({
    now: () => t,
    members: () => members,
    identity: () => "driver",
    charge() {},
    deliver() {},
    schedule() {},
  });
  const frame = streamUpdate(
    streamHeader("auth:stream:test"),
    Uint8Array.of(1),
  );
  sample(a);
  t = 33;
  const point = sample(a)!;
  point.context();
  t = 600;
  for (let i = 0; i < 8; i++) expect(relay.accept(a, frame)).toBeUndefined();
  t++;
  point.admitted();
  expect(relay.accept(a, frame, 9, point)).toBe("limit_exceeded");
  point.finish("rejected");
  expect(rows).toEqual([
    {
      event: "stream_timing",
      outcome: "rate_limited",
      ingressGapMs: 33,
      ingressRun: 1,
      precedingGapMs: 33,
      checkGapMs: 1,
      contextMs: 0,
      admissionMs: 568,
      totalMs: 568,
    },
  ]);
});

test("operator timing requires matching project, shard and unexpired UTC window", () => {
  let t = 10;
  const env = {
    LIVE_STREAM_SAMPLE_EVERY: "16",
    LIVE_STREAM_SAMPLE_PROJECT_ID: "fixture",
    LIVE_STREAM_SAMPLE_HUB: "shard-1",
    LIVE_STREAM_SAMPLE_UNTIL: new Date(20).toISOString(),
  };
  for (const key of Object.keys(env))
    expect(
      scopedStreamTimer({ ...env, [key]: undefined }, () => t),
    ).toBeUndefined();
  const sample = scopedStreamTimer(
    env,
    () => t,
    () => 0,
  )!;
  const att = { projectId: "fixture", hub: "shard-1" };
  expect(sample({}, att)).toBeDefined();
  expect(sample({}, { ...att, projectId: "elsewhere" })).toBeUndefined();
  expect(sample({}, { ...att, hub: "global" })).toBeUndefined();
  expect(sample({}, null)).toBeUndefined();
  t = 20;
  expect(sample({}, att)).toBeUndefined();
  expect(scopedStreamTimer(env, () => t)).toBeUndefined();
});
