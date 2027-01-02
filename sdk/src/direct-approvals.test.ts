import { expect, test } from "bun:test";
import { directBatchRoom, packDirectApprovals, type DirectSubmission } from "./sessions.js";

// Packing is transport-only. The real runtime tests issue and verify the grants.
function game(slot: number, group = "cup", count = 1): DirectSubmission {
  const room = directBatchRoom(group, slot);
  const players = ["a", "b"];
  const transcript = JSON.stringify([Array(count * 2).fill(0)]);
  return {
    proposal: { room, players, actor: "a", transcript, version: "v1" },
    approvals: players.map(actor => ({
      actor, room, publicKey: actor.repeat(87), expiresAt: 900_000, proof: "p".repeat(43),
      until: 60_000, signature: "s".repeat(86),
    })),
  };
}

test("signed packets respect independent group, room, replay and wire limits", async () => {
  const matches = Array.from({ length: 65 }, (_, i) => game(i));
  const packets = await packDirectApprovals([...matches, game(0, "other")], { compress: false });
  expect(packets.map(p => [p.group, p.payload[0], JSON.parse(p.payload.slice(1)).length]))
    .toEqual([["cup", "j", 64], ["cup", "j", 1], ["other", "j", 1]]);
  const long = Array.from({ length: 5 }, (_, i) => game(i, "cup", 8192));
  expect(await packDirectApprovals(long)).toHaveLength(2);
  const plain = await packDirectApprovals(long, { compress: false });
  expect(plain).toHaveLength(5);
  for (const packet of plain) expect(Buffer.byteLength(JSON.stringify(packet))).toBeLessThanOrEqual(63 * 1024);
  expect(await packDirectApprovals(matches, { maxMatches: 16 })).toHaveLength(5);
  expect(await packDirectApprovals(matches, { maxInputs: 32 })).toHaveLength(3);
  await expect(packDirectApprovals(long, { maxInputs: 2 })).rejects.toThrow();
  await expect(packDirectApprovals([game(0, "cup", 8193)])).rejects.toThrow();
  for (const options of [{ maxMatches: 65 }, { maxMatches: 0 }, { maxInputs: 36865 }, { maxInputs: -1 }])
    await expect(packDirectApprovals(matches, options)).rejects.toThrow();
});

test("ambiguous, unpaired or oversized batches fail before transport", async () => {
  const item = game(0);
  const [a, b] = item.approvals;
  for (const input of [[], [item, item], [{ ...item, approvals: [a!] }],
    [{ ...item, approvals: [a!, { ...b!, room: "other:1" }] }],
    [{ ...item, approvals: [a!, { ...b!, publicKey: a!.publicKey }] }],
    Array.from({ length: 257 }, (_, i) => game(i % 256, "cup" + Math.floor(i / 256)))])
    await expect(packDirectApprovals(input)).rejects.toThrow();
});
