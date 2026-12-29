import { query, mutation } from "andromedus/functions";
import { v } from "andromedus/values";

// One personal checkpoint per player. Never use player claims to award prizes.
export const load = query({
  args: {},
  handler: async ctx => {
    const player = ctx.auth.getUser();
    if (!player) throw Error("Player identity required");
    const row = await ctx.db.query("checkpoints")
      .withIndex("by_owner", q => q.eq("owner", player.id)).first();
    return row ? { level: row.level, revision: row.revision } : { level: 0, revision: 0 };
  },
});

export const save = mutation({
  args: { level: v.number(), revision: v.number() },
  handler: async (ctx, { level, revision }) => {
    const player = ctx.auth.getUser();
    if (!player) throw Error("Player identity required");
    if (!Number.isSafeInteger(level) || level < 1 || level > 999) throw Error("Invalid level");
    const row = await ctx.db.query("checkpoints")
      .withIndex("by_owner", q => q.eq("owner", player.id)).first();
    // This read and write share the mutation transaction. Revision zero is create-only.
    if ((row?.revision ?? 0) !== revision) return { conflict: true };
    const next = { level, revision: revision + 1 };
    if (row) {
      if (typeof row._id !== "string") throw Error("Invalid checkpoint ID");
      await ctx.db.patch("checkpoints", row._id, next);
    } else {
      await ctx.db.insert("checkpoints", { owner: player.id, ...next });
    }
    return { conflict: false, ...next };
  },
});
