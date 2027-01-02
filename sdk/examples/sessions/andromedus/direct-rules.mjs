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

// Two cells per character. Three 64-cell boards fit one batch slot.
export function packBoard(cells) {
  const colors = ".rb";
  let packed = "";
  for (let i = 0; i < cells.length; i += 2)
    packed += String(colors.indexOf(cells[i]) * 3 + colors.indexOf(cells[i + 1]));
  return packed;
}

export function unpackBoard(packed) {
  const colors = ".rb";
  let cells = "";
  for (const pair of packed) cells += colors[Math.floor(Number(pair) / 3)] + colors[Number(pair) % 3];
  return cells;
}
