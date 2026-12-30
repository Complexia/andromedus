import { query } from "./_generated/server";
import { v } from "andromedus/values";
import { replay } from "../physics.mjs";

// Synthetic timing probe. This query never writes to a leaderboard.
export const check = query({
  args: { inputs: v.string() },
  handler: (_ctx, { inputs }) => replay(inputs),
});
