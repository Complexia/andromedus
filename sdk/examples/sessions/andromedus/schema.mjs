import { defineSchema, defineTable } from "andromedus/schema";
import { directReceiptTable, sessionTable } from "andromedus/sessions";
import { v } from "andromedus/values";

export default defineSchema({
  // For new databases, cluster by ID to avoid a separate ID index.
  sessions: sessionTable().clustered(["_id"]),
  sessionReceipts: directReceiptTable(),
  results: defineTable({ room: v.string(), winner: v.string(), ticks: v.number() }).uniqueIndex("by_room", [
    "room",
  ]),
});
