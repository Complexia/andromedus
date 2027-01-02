import { AppError, mutation, query } from "andromedus/functions";
import { defineSignedDirectSettlement, directBatchResult, grantDirectKey } from "andromedus/sessions";
import { v } from "andromedus/values";
import { paint, packBoard, unpackBoard } from "./direct-rules.mjs";

// Two pairs with one rematch each on the same hub. Use the server's current assignments
// and collector permissions in a real game. Never take the roster from a client.
const pairs = [
  { players: ["alice", "bob"], rooms: ["signed:0", "signed:2"] },
  { players: ["carol", "dave"], rooms: ["signed:1", "signed:3"] },
];
const assigned = new Map(pairs.flatMap(pair => pair.rooms.map(room => [room, pair])));

function requireMember(ctx, room) {
  const pair = assigned.get(room);
  if (!pair?.players.includes(ctx.auth.requireUser().id)) throw new AppError("Not a player");
  return pair;
}

export const join = mutation({
  args: { room: v.string(), publicKey: v.string() },
  async handler(ctx, { room, publicKey }) {
    const { players, rooms } = requireMember(ctx, room);
    const grant = await grantDirectKey(ctx, publicKey, "signed:submit");
    return { players, grant, rematches: rooms.filter(id => id !== room) };
  },
});

export const submit = defineSignedDirectSettlement({
  ...paint,
  rosters(ctx, rooms) {
    if (ctx.auth.requireUser().id !== "curator") throw new AppError("Collector required");
    return rooms.map(room => assigned.get(room)?.players ?? null);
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
