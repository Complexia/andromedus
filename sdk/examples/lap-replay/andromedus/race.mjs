import { compute, query } from "./_generated/server";
import { v } from "andromedus/values";
import { replay } from "../physics.mjs";

// Synthetic timing probe. This query never writes to a leaderboard.
export const check = query({
  args: { inputs: v.string() },
  handler: (_ctx, { inputs }) => replay(inputs),
});

// Compare both paths with the same inputs. Use a small budget for this fixture.
export const simulate = compute({
  cpu: "100ms",
  args: { inputs: v.string() },
  handler: (_ctx, { inputs }) => replay(inputs),
});
