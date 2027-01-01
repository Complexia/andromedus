import { mutation, query } from "andromedus/functions";
import { v } from "andromedus/values";
import { player } from "../access.mjs";
import { emptyPack, newIsland, move } from "../island.mjs";

async function read(ctx, room) {
  const owner = player(ctx, room);
  const island = await ctx.db.query("islands").where({ room }).first();
  const pack = await ctx.db.query("packs").where({ room, owner }).first();
  const world = island ? JSON.parse(island.state) : newIsland();
  const bag = pack ? JSON.parse(pack.state) : emptyPack();
  return { island, pack, world, bag, owner, revision: island?.revision ?? 0 };
}

export const snapshot = query({
  args: { room: v.string() },
  handler: async (ctx, { room }) => {
    const { world, bag, revision } = await read(ctx, room);
    return { world, bag, revision };
  },
});

export const act = mutation({
  args: { room: v.string(), action: v.string(), revision: v.number() },
  handler: async (ctx, { room, action, revision }) => {
    const current = await read(ctx, room);
    const { world, bag, island, pack, owner } = current;
    if (current.revision !== revision || !move(world, bag, action, owner)) return false;
    const next = { revision: revision + 1, state: JSON.stringify(world) };
    if (island) await ctx.db.patch("islands", island._id, next);
    else await ctx.db.insert("islands", { room, ...next });
    const state = JSON.stringify(bag);
    if (pack) await ctx.db.patch("packs", pack._id, { state });
    else await ctx.db.insert("packs", { room, owner, state });
    return true;
  },
});
