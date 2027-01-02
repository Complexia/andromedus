import { anyApi } from "andromedus/functions";
import { createDirectSession, createDirectSigner, packDirectApprovals } from "andromedus/sessions";
import { paint } from "./andromedus/direct-rules.mjs";

// On each player's device, call once when joining. Exchange the board's
// input and seal packets over your own authenticated, reliable channel.
export async function joinBoard(client, room, subtle) {
  const signer = await createDirectSigner(subtle);
  const { players, grant } = await client.mutation(anyApi.signed.join, { room, publicKey: signer.publicKey });
  const board = createDirectSession(paint, { room, players, actor: grant.actor });
  return {
    board,
    expiresAt: grant.expiresAt,
    async approve() {
      const proposal = board.proposal();
      return { proposal, approval: await signer.approve(grant, proposal) };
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
