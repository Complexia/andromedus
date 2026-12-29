import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  checkpoints: defineTable({
    owner: v.string(), level: v.number(), revision: v.number(),
  }).index("by_owner", ["owner"]),
});
