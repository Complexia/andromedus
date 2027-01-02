import { packBoard, paint, unpackBoard } from "./direct-rules.mjs";
import { defineDirectSettlement, defineSession, directBatchResult } from "andromedus/sessions";
import { AppError, query } from "andromedus/functions";
import { v } from "andromedus/values";

// Two test identities. Replace with a lookup of the match roster in ctx.db.
const players = () => ["alice", "bob"];

// A sprint. Clients send throttle changes. The server decides distance and winner.
export const sprint = defineSession({
  version: "sprint-1",
  players,
  hz: 30,
  checkpointMs: 2000,
  input: v.boolean(),
  initial: ({ players }) => ({ cars: players.map((id) => ({ id, gas: false, distance: 0 })), winner: "" }),
  apply(state, gas, { actor }) {
    state.cars.find((c) => c.id === actor).gas = gas;
    return state;
  },
  step(state) {
    for (const car of state.cars) if (car.gas) car.distance++;
    const winners = state.cars.filter((car) => car.distance >= 30);
    if (winners.length) state.winner = winners.length > 1 ? "tie" : winners[0].id;
    return state;
  },
  finished: (state) => !!state.winner,
  async commit(db, { winner }, { room, tick }) {
    await db.insert("results", { room, winner, ticks: tick });
  },
});

export const result = query({
  args: { room: v.string() },
  handler(ctx, { room }) {
    if (!players().includes(ctx.auth.requireUser().id)) throw new AppError("Not a player");
    return ctx.db.query("results").where({ room }).first();
  },
});

// Shared pixel board. Resolve conflicting cells in server order, save every
// eight edits, and seal the final board when both artists sign off.
const boardRules = {
  players,
  input: v.union(v.object({ cell: v.number(), ink: v.string() }), v.literal("sign")),
  initial: () => ({ cells: Array(64).fill(""), signed: [] }),
  apply(state, input, { actor }) {
    if (input === "sign") {
      if (!state.signed.includes(actor)) state.signed.push(actor);
    } else {
      if (
        !Number.isInteger(input.cell) ||
        input.cell < 0 ||
        input.cell >= 64 ||
        !/^#[0-9a-f]{6}$/i.test(input.ink)
      )
        throw new AppError("Invalid pixel");
      state.cells[input.cell] = input.ink;
      state.signed = [];
    }
    return state;
  },
  finished: (state, { players }) => state.signed.length === players.length,
};

export const board = defineSession({ ...boardRules, version: "board-1", checkpointEvery: 8 });

// Disposable sketches only. Crash recovery can lose up to 1,023 edits.
// Each participant signs the final board to commit the result immediately.
export const sketch = defineSession({
  ...boardRules,
  version: "sketch-1",
  maxBatch: 32,
  checkpointEvery: 1024,
  checkpointMs: 30_000,
});

// Each player approves their own copy. One receipt covers the whole series.
export const saveArt = defineDirectSettlement({
  ...paint,
  players,
  // Keep 64 cells per finished board. Discard inputs and temporary signatures.
  result: ({ cells }) => cells,
});

// Assign rooms with directBatchRoom(groupId, slot) during matchmaking.
// Each series has its own roster, replay and approvals. The same two test
// identities are used for every room in this example.
function galleryPlayers(ctx, room) {
  // The signed example owns this group, with separate per-room rosters.
  if (room.startsWith("signed:")) throw new AppError("Reserved group");
  return players();
}

export const saveGallery = defineDirectSettlement({
  ...paint,
  players: galleryPlayers,
  batch: { maxWaitMs: 50 },
  result: ({ cells }) => packBoard(cells),
});

export const artwork = query({
  args: { room: v.string() },
  async handler(ctx, { room }) {
    if (!galleryPlayers(ctx, room).includes(ctx.auth.requireUser().id)) throw new AppError("Not a player");
    const boards = await directBatchResult(ctx.db, room);
    return boards?.map(unpackBoard) ?? null;
  },
});
