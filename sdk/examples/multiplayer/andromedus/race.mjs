import { query, mutation } from "andromedus/functions";
import { v } from "andromedus/values";
import { player } from "../access.mjs";
import { course, replay } from "../circuit.mjs";

const entry = (ctx, room, owner) => ctx.db.query("laps").where({ room, owner, course }).first();

export const start = mutation({
  args: { room: v.string() },
  handler: async (ctx, { room }) => {
    const owner = player(ctx, room);
    const row = await entry(ctx, room, owner);
    const run = (row?.run ?? 0) + 1;
    if (row) await ctx.db.patch("laps", row._id, { run, open: true });
    else await ctx.db.insert("laps", { room, owner, course, run, open: true, best: 0 });
    return { run, course };
  },
});

export const finish = mutation({
  args: { room: v.string(), run: v.number(), inputs: v.string() },
  handler: async (ctx, { room, run, inputs }) => {
    const row = await entry(ctx, room, player(ctx, room));
    if (!row?.open || row.run !== run || !replay(inputs)) return false;
    await ctx.db.patch("laps", row._id, {
      open: false,
      best: Math.min(row.best || Infinity, inputs.length),
    });
    return true;
  },
});

export const times = query({
  args: { room: v.string() },
  handler: async (ctx, { room }) => {
    player(ctx, room);
    const rows = await ctx.db.query("laps").where({ room, course }).collect();
    return rows
      .filter((r) => r.best)
      .sort((a, b) => a.best - b.best)
      .slice(0, 10)
      .map(({ owner, best }) => ({ owner, best }));
  },
});
