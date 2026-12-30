import { action, internalCompute, internalMutation, internalQuery, mutation, query } from "./_generated/server";
import { internal } from "./_generated/api";
import { v } from "andromedus/values";
import { course, replay } from "../physics.mjs";

function entry(ctx) {
  const player = ctx.auth.requireUser().id;
  return ctx.db.query("laps").where({ player, course }).first();
}

// One active run per player and course. Starting again replaces that run.
export const begin = mutation(async ctx => {
  const player = ctx.auth.requireUser().id;
  const row = await entry(ctx);
  const run = (row?.run ?? 0) + 1;
  if (row) await ctx.db.patch("laps", row._id, { run, open: true });
  else await ctx.db.insert("laps", { player, course, run, open: true, bestTicks: 0 });
  return { run, course };
});

export const best = query(async ctx => (await entry(ctx))?.bestTicks || null);

function candidate(row, run, ticks) {
  return row?.open && row.run === run && (!row.bestTicks || ticks < row.bestTicks);
}

export const eligible = internalQuery({
  args: { run: v.number(), ticks: v.number() },
  handler: async (ctx, { run, ticks }) => Boolean(candidate(await entry(ctx), run, ticks)),
});

export const verify = internalCompute({
  cpu: "500ms",
  args: { inputs: v.string() },
  handler: (ctx, { inputs }) => ({ player: ctx.userId, finish: replay(inputs) }),
});

export const record = internalMutation({
  args: { run: v.number(), player: v.string(), version: v.string(), ticks: v.number() },
  handler: async (ctx, { run, player, version, ticks }) => {
    const row = await entry(ctx);
    if (player !== ctx.auth.requireUser().id || version !== course || !candidate(row, run, ticks)) return false;
    await ctx.db.patch("laps", row._id, { open: false, bestTicks: ticks });
    return true;
  },
});

export const submit = action({
  args: { run: v.number(), inputs: v.string() },
  handler: async (ctx, { run, inputs }) => {
    ctx.auth.requireUser();
    if (inputs.length > 14400 || !/^[012]+$/.test(inputs)) return false;
    // One command per tick. Only use this cheap check to reject a candidate.
    if (!await ctx.runQuery(internal.ranked.eligible, { run, ticks: inputs.length })) return false;
    const { player, finish } = await ctx.runCompute(internal.ranked.verify, { inputs });
    if (!finish || finish.ticks !== inputs.length) return false;
    return ctx.runMutation(internal.ranked.record, {
      run, player, version: finish.course, ticks: finish.ticks,
    });
  },
});
