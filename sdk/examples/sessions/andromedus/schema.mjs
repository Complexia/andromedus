import { defineSchema, defineTable } from "andromedus/schema";
import { sessionTable } from "andromedus/sessions";
import { v } from "andromedus/values";

export default defineSchema({
  sessions: sessionTable(),
  results: defineTable({ room: v.string(), winner: v.string(), ticks: v.number() }).uniqueIndex("by_room", [
    "room",
  ]),
});
