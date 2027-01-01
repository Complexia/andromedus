import { query, mutation } from "andromedus/functions";
import { v } from "andromedus/values";
import { player } from "../access.mjs";

export const list = query({
  args: { room: v.string() },
  handler: async (ctx, { room }) => {
    player(ctx, room);
    const rows = await ctx.db.query("marks").where({ room }).collect();
    return rows
      .filter((r) => !r.removed)
      .sort((a, b) => a._creationTime - b._creationTime || a.key.localeCompare(b.key))
      .map(({ key, owner, ink, body, x, y, rev }) => ({ _id: key, key, owner, ink, body, x, y, rev }));
  },
});

// Each stroke or note has an independent revision. A tombstone prevents a
// delayed create from resurrecting an erased mark after a lost response.
export const apply = mutation({
  args: {
    room: v.string(),
    key: v.string(),
    ink: v.number(),
    body: v.string(),
    x: v.number(),
    y: v.number(),
    rev: v.number(),
    removed: v.boolean(),
  },
  handler: async (ctx, mark) => {
    const { room, key, ink, body, x, y, rev, removed } = mark;
    const owner = player(ctx, room);
    if (
      !/^[0-9a-f-]{36}$/.test(key) ||
      !Number.isInteger(ink) ||
      ink < 0 ||
      ink > 4 ||
      !Number.isInteger(x) ||
      !Number.isInteger(y) ||
      x < 0 ||
      x > 960 ||
      y < 0 ||
      y > 540 ||
      !Number.isSafeInteger(rev) ||
      rev < 0
    )
      throw Error("Invalid mark");
    if (body.startsWith("#")) {
      if (!body.slice(1).trim() || body.length > 81) throw Error("Invalid note");
    } else {
      if (body.length > 290) throw Error("Stroke too long");
      const points = JSON.parse(body);
      if (
        !Array.isArray(points) ||
        points.length < 2 ||
        points.length > 72 ||
        points.length % 2 ||
        !points.every((p, i) => Number.isInteger(p) && p >= 0 && p <= (i % 2 ? 540 : 960))
      )
        throw Error("Invalid stroke");
    }
    const row = await ctx.db.query("marks").where({ room, key }).first();
    if (!row) {
      if (removed || rev) return "conflict";
      if ((await ctx.db.query("marks").where({ room }).count()) >= 100) return "full";
      await ctx.db.insert("marks", { ...mark, owner, rev: 1 });
    } else {
      if (
        row.rev === rev + 1 &&
        row.body === body &&
        row.ink === ink &&
        row.x === x &&
        row.y === y &&
        row.removed === removed &&
        row.owner === owner
      )
        return "saved";
      if (
        row.removed ||
        row.rev !== rev ||
        (removed && row.owner !== owner) ||
        (!removed && (!row.body.startsWith("#") || row.body !== body || row.ink !== ink))
      )
        return "conflict";
      await ctx.db.patch("marks", row._id, { x, y, removed, rev: rev + 1 });
    }
    return "saved";
  },
});
