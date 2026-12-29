import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  boards: defineTable({
    owner: v.string(), lights: v.number(), moves: v.number(), revision: v.number(),
  }).uniqueIndex("by_owner", ["owner"]),
});
