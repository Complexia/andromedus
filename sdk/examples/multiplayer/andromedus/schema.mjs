import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  laps: defineTable({
    room: v.string(),
    owner: v.string(),
    course: v.string(),
    run: v.number(),
    open: v.boolean(),
    best: v.number(),
  }).uniqueIndex("by_driver", ["room", "owner", "course"]),
  marks: defineTable({
    room: v.string(),
    key: v.string(),
    owner: v.string(),
    ink: v.number(),
    body: v.string(),
    x: v.number(),
    y: v.number(),
    rev: v.number(),
    removed: v.boolean(),
  }).uniqueIndex("by_key", ["room", "key"]),
  islands: defineTable({
    room: v.string(),
    revision: v.number(),
    state: v.string(),
  }).uniqueIndex("by_room", ["room"]),
  packs: defineTable({
    room: v.string(),
    owner: v.string(),
    state: v.string(),
  }).uniqueIndex("by_player", ["room", "owner"]),
});
