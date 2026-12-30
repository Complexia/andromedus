import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  laps: defineTable({
    player: v.string(), course: v.string(), run: v.number(), open: v.boolean(), bestTicks: v.number(),
  }).uniqueIndex("by_player_course", ["player", "course"]),
});
