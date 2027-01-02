import { anyApi } from "andromedus/functions";
import { createDirectSession, createDirectPlayer, packDirectApprovals } from "andromedus/sessions";
import { paint } from "./andromedus/direct-rules.mjs";

// Keep one player for each client in this gallery. Clear it on exit or
// when an external authentication provider switches accounts.
const players = new WeakMap();
export function leaveGallery(client) {
  players.get(client)?.clear();
  players.delete(client);
}

// Exchange the board's input and seal packets over your own authenticated,
// reliable channel. Join only the rooms the server assigned to this pair.
export async function joinBoard(client, room, subtle) {
  let player = players.get(client);
  if (!player) {
    player = createDirectPlayer(client, anyApi.signed.join, { subtle });
    players.set(client, player);
  }
  const seat = await player.join(room);
  const board = createDirectSession(paint, seat);
  return {
    board,
    rooms: seat.rooms,
    expiresAt: seat.expiresAt,
    async approve() {
      const proposal = board.proposal();
      return { proposal, approval: await seat.approve(proposal) };
    },
  };
}

// The collector receives one proposal and both approvals per match.
// It uses its own authenticated client and never needs a player's token.
export async function saveBoards(collector, submissions, packing) {
  const packets = await packDirectApprovals(submissions, packing);
  const committed = [], rejected = [];
  // Let adjacent packets share a checkpoint. Bound each wave so even a
  // large gallery can't put hundreds of requests in flight on one socket.
  for (let i = 0; i < packets.length; i += 8) {
    const replies = await Promise.all(packets.slice(i, i + 8)
      .map(packet => collector.mutation(anyApi.signed.submit, packet)));
    for (const reply of replies) {
      committed.push(...reply.committed);
      rejected.push(...reply.rejected);
    }
  }
  return { committed, rejected };
}
