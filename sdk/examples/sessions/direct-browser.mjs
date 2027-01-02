// Bind a dedicated, already authenticated RTCDataChannel. Pairing, signaling,
// consent to peer connections and any TURN relay are the application's job.
import { createDirectSession } from "andromedus/sessions";
import { paint } from "./andromedus/direct-rules.mjs";

export function connectBoard(channel, options, render, onDisconnect) {
  if (channel.readyState !== "open" || !channel.ordered ||
      channel.maxRetransmits != null || channel.maxPacketLifeTime != null)
    throw Error("Use an open, reliable, ordered channel.");
  const board = createDirectSession(paint, options);
  let stopped = false;
  function stop() {
    stopped = true;
    channel.removeEventListener("message", receive);
    channel.removeEventListener("close", fail);
    channel.removeEventListener("error", fail);
  }
  function fail(error) {
    if (stopped) return;
    stop();
    onDisconnect(error);
  }
  function drawBoard() {
    const { cells, signed } = board.state;
    render({ cells: Array.from(cells, c => c === "r" ? "#ff0000" : c === "b" ? "#0000ff" : ""), signed }, board.sealed);
  }
  function update() {
    if (board.needsSeal) channel.send(board.seal());
    drawBoard();
  }
  function receive({ data }) {
    try {
      board.receive(data);
      update();
    } catch (error) { fail(error); }
  }
  channel.addEventListener("message", receive);
  channel.addEventListener("close", fail);
  channel.addEventListener("error", fail);
  return {
    // Let the UI retry a busy channel before predicting additional edits.
    draw(action) {
      if (stopped || channel.readyState !== "open") throw Error("Disconnected");
      if (board.paused || channel.bufferedAmount > 64 * 1024) return false;
      const packet = board.push(action);
      try {
        channel.send(packet);
        update();
      } catch (error) {
        fail(error);
        throw error;
      }
      return true;
    },
    // Coordinate starting another round with the other player first.
    nextRound: () => { board.nextRound(); drawBoard(); },
    proposal: () => board.proposal(),
    stop,
  };
}
