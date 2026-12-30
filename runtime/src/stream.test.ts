import { expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import { StreamRelay } from "./stream-relay";
import { readStreamBatch, streamHeader, streamUpdate } from "./stream";

test("local and hosted servers ship the same codec and relay", () => {
  for (const name of ["stream.ts", "stream-relay.ts"]) {
    const sdk = import.meta.dir + "/../../sdk/src/" + name;
    if (existsSync(sdk)) expect(readFileSync(sdk, "utf8")).toBe(readFileSync(import.meta.dir + "/" + name, "utf8"));
  }
});

test("one tick across rooms, one shared batch per room, bounded fanout", () => {
  const topic = "auth:stream:locked:" + "x".repeat(64);
  const peers = Array.from({ length: 33 }, (_, i) => ({ id: String(i).padStart(255, "a") }));
  const a = new Set(peers);
  const b = new Set(peers.slice(0, 2));
  const ticks: (() => void)[] = [];
  const deliveries: Uint8Array[] = [];
  let charges = 0;
  const relay = new StreamRelay<{ id: string }>({
    now: () => 0,
    members: (_, key) => key === topic ? a : b,
    identity: peer => peer.id,
    schedule: run => ticks.push(run),
    deliver: (_, bytes) => deliveries.push(bytes),
    charge: () => charges++,
  });
  const frame = streamUpdate(streamHeader(topic), new Uint8Array(512));
  const sender = peers[0]!;
  expect(relay.accept(sender, frame)).toBe("limit_exceeded");
  a.delete(peers[32]!);
  for (const peer of a) expect(relay.accept(peer, frame)).toBeUndefined();
  expect(relay.accept(sender, streamUpdate(streamHeader("auth:stream:b"), Uint8Array.of(2)))).toBeUndefined();
  expect(ticks).toHaveLength(1);
  expect(charges).toBe(33);
  ticks[0]!();
  expect(deliveries).toHaveLength(33);
  expect(new Set(deliveries).size).toBe(2);
  expect(readStreamBatch(deliveries[0]!)?.samples).toHaveLength(32);
  expect(readStreamBatch(deliveries[32]!)?.topic).toBe("auth:stream:b");
  expect(readStreamBatch(deliveries[0]!.subarray(0, -1))).toBeUndefined();
  expect(readStreamBatch(frame)).toBeUndefined();
  for (const invalid of [frame.slice(0, 2), streamHeader(topic), new Uint8Array([...frame, 1]), Uint8Array.of(0xa1, 1, 255, 0)]) {
    expect(relay.accept(sender, invalid)).toBe("invalid");
  }
  expect(charges).toBe(33);
  expect(ticks).toHaveLength(1);
});
