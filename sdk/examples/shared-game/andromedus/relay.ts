import { mutation, query } from "andromedus/functions";
import { v } from "andromedus/values";

export const board = query({
  args: {},
  handler: async ctx => {
    const user = ctx.auth.getUser();
    if (!user || user.isAnonymous !== false) throw Error("Sign in to play");
    const row = await ctx.db.query("boards").where({ owner: user.id }).first();
    return row ? { lights: row.lights, moves: row.moves, revision: row.revision }
      : { lights: 0, moves: 0, revision: 0 };
  },
});

export const play = mutation({
  args: { cell: v.number(), revision: v.number() },
  handler: async (ctx, { cell, revision }) => {
    const user = ctx.auth.getUser();
    if (!user || user.isAnonymous !== false) throw Error("Sign in to play");
    if (!Number.isInteger(cell) || cell < -1 || cell > 8) throw Error("Choose a lantern");
    const row = await ctx.db.query("boards").where({ owner: user.id }).first();
    // A stale tap (including a retried reset) cannot flip a newer board.
    if ((row?.revision ?? 0) !== revision) return false;
    if (cell !== -1 && row?.lights === 511) return false;
    // One bit per lantern, in reading order. -1 restarts without reusing a revision.
    const masks = [11, 23, 38, 89, 186, 308, 200, 464, 416];
    const next = {
      lights: cell === -1 ? 0 : (Number(row?.lights ?? 0) ^ masks[cell]!),
      moves: cell === -1 ? 0 : Number(row?.moves ?? 0) + 1,
      revision: revision + 1,
    };
    if (row) await ctx.db.patch("boards", String(row._id), next);
    else await ctx.db.insert("boards", { owner: user.id, ...next });
    return true;
  },
});
