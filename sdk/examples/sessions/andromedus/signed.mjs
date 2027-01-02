import { AppError, mutation, query } from "andromedus/functions";
import { defineSignedDirectSettlement, directBatchResult, grantDirectKey } from "andromedus/sessions";
import { v } from "andromedus/values";
import { paint, packBoard, unpackBoard } from "./direct-rules.mjs";

// Two test matches on the same hub. Use the server's current assignments
// and collector permissions in a real game. Never take the roster from a client.
const assigned = new Map([
  ["signed:0", ["alice", "bob"]],
  ["signed:1", ["carol", "dave"]],
]);

function requireMember(ctx, room) {
  const players = assigned.get(room);
  if (!players?.includes(ctx.auth.requireUser().id)) throw new AppError("Not a player");
  return players;
}

export const join = mutation({
  args: { room: v.string(), publicKey: v.string() },
  async handler(ctx, { room, publicKey }) {
    const players = requireMember(ctx, room);
    const grant = await grantDirectKey(ctx, publicKey, "signed:submit");
    return { players, grant };
  },
});

export const submit = defineSignedDirectSettlement({
  ...paint,
  rosters(ctx, rooms) {
    if (ctx.auth.requireUser().id !== "curator") throw new AppError("Collector required");
    return rooms.map(room => assigned.get(room) ?? null);
  },
  result: ({ cells }) => packBoard(cells),
});

export const saved = query({
  args: { room: v.string() },
  async handler(ctx, { room }) {
    requireMember(ctx, room);
    const boards = await directBatchResult(ctx.db, room);
    return boards?.map(unpackBoard) ?? null;
  },
});
