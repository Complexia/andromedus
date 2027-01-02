import { v } from "andromedus/values";

// Shared by the browser and the backend. A red cell uses 0–63, blue
// uses 64–127. Both artists sign the finished board with action 128.
export const paint = {
  version: "direct-1",
  input: v.int(),
  initial: () => ({ cells: ".".repeat(64), signed: [] }),
  apply(state, action, { actor }) {
    if (action < 0 || action > 128) throw Error("Unknown action");
    if (action === 128) {
      if (!state.signed.includes(actor)) state.signed.push(actor);
    } else {
      const cell = action % 64;
      const color = action >= 64 ? "b" : "r";
      state.cells = state.cells.slice(0, cell) + color + state.cells.slice(cell + 1);
      state.signed = [];
    }
    return state;
  },
  finished: state => state.signed.length === 2,
};
