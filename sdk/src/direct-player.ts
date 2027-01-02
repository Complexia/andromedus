import type { AndromedusClient } from "./client.js";
import { createDirectSigner, type DirectApproval } from "./direct-approvals.js";
import { batchAddress, match, type DirectProposal } from "./direct-sessions.js";
import { AppError, type FunctionReference } from "./functions.js";
import type { DirectGrant } from "./session-codec.js";

/** The join mutation assigns optional rematch rooms to the same ordered pair.
 * These are hints for local play. Settlement still checks each current roster. */
export interface DirectRegistration {
  players: readonly string[];
  grant: DirectGrant;
  rematches?: readonly string[];
}

export interface DirectSeat {
  readonly room: string;
  /** The requested room and its server-assigned rematches, including prior rooms. */
  readonly rooms: readonly string[];
  readonly players: readonly [string, string];
  readonly actor: string;
  /** Deadline of the grant at join. Approval can refresh it on demand. */
  readonly expiresAt: number;
  /** Approve only your own sealed proposal, never a collector's copy. */
  approve(proposal: DirectProposal): Promise<DirectApproval>;
}

type Entry = {
  rooms: readonly string[];
  players: DirectSeat["players"];
  grant: DirectGrant;
  signer: Awaited<ReturnType<typeof createDirectSigner>>;
};
type Pending = { room: string; result: Promise<Entry> };

function changed(): never {
  throw new AppError("Direct session changed. Join again.", { code: "unauthorized" });
}

/** Keep one per signed-in player, client and join handler. Credentials and
 * private keys never go to the collector or a persistent cache. */
export function createDirectPlayer(
  client: Pick<AndromedusClient, "mutation" | "getDirectScope">,
  join: FunctionReference<"mutation", "public", { room: string; publicKey: string }, DirectRegistration>,
  options: { subtle?: SubtleCrypto } = {},
) {
  const rooms = new Map<string, Entry>();
  let owner: string | undefined;
  let scope = client.getDirectScope();
  let generation = 0;
  let pending: Pending | undefined;

  function clear() {
    scope = client.getDirectScope();
    generation++;
    rooms.clear();
    owner = undefined;
    pending = undefined;
  }

  function check(at: number) {
    if (scope !== client.getDirectScope()) clear();
    if (at !== generation) changed();
  }

  async function register(room: string, at: number): Promise<Entry> {
    const signer = await createDirectSigner(options.subtle);
    check(at);
    const result = await client.mutation(join, { room, publicKey: signer.publicKey });
    check(at);
    if (!result?.grant) throw new AppError("Missing direct registration.");
    const { players } = match(room, result.players);
    const grant = { ...result.grant };
    if (owner !== undefined && owner !== grant.actor) {
      clear();
      changed();
    }
    if (grant.publicKey !== signer.publicKey || !players.includes(grant.actor) ||
        !Number.isSafeInteger(grant.expiresAt) || grant.expiresAt <= Date.now() ||
        typeof grant.proof !== "string" || !/^[A-Za-z0-9_-]{43}$/.test(grant.proof))
      throw new AppError("Invalid or expired direct registration.");
    const { rematches: others = [] } = result;
    if (!Array.isArray(others) || others.length > 255) throw new AppError("Invalid rematch list.");
    const assigned = new Set([room]);
    for (const next of others) {
      if (typeof next !== "string" || !batchAddress(next) || assigned.has(next))
        throw new AppError("Expected distinct, assigned rematch rooms.");
      assigned.add(next);
    }
    // Validate the entire response before publishing any of its seats.
    owner = grant.actor;
    const entry = { grant, players, signer, rooms: Object.freeze([...assigned]) };
    for (const id of assigned) {
      rooms.delete(id);
      if (rooms.size === 256) rooms.delete(rooms.keys().next().value!);
      rooms.set(id, entry);
    }
    return entry;
  }

  async function registration(room: string, at: number): Promise<Entry> {
    for (;;) {
      check(at);
      const existing = rooms.get(room);
      if (existing && existing.grant.expiresAt > Date.now()) return existing;
      if (!pending) {
        const request = { room, result: register(room, at) };
        pending = request;
        try { return await request.result; }
        finally { if (pending === request) pending = undefined; }
      }
      if (pending.room === room) return pending.result;
      // An in-flight join may cover this rematch too. A denied join for
      // a different room must not deny this one.
      try { await pending.result; } catch { /* Check this room independently. */ }
    }
  }

  return {
    /** Forget all grants and invalidate previously returned seats, including in-flight joins. */
    clear,
    async join(room: string): Promise<DirectSeat> {
      if (typeof room !== "string" || !batchAddress(room)) throw new AppError("Expected a direct batch room.");
      if (scope !== client.getDirectScope()) clear();
      const at = generation;
      const { players, rooms: assigned, grant: { actor, expiresAt } } = await registration(room, at);
      check(at);
      const samePlayers = (ids: readonly string[]) =>
        ids.length === 2 && players[0] === ids[0] && players[1] === ids[1];
      return Object.freeze({
        room, players, rooms: assigned, actor, expiresAt,
        async approve(proposal: DirectProposal) {
          check(at);
          if (proposal.actor !== actor || proposal.room !== room || !samePlayers(proposal.players))
            throw new AppError("The proposal does not match this seat.");
          const local = { room, actor, players: [...players], version: proposal.version, transcript: proposal.transcript };
          const entry = await registration(room, at);
          check(at);
          if (entry.grant.actor !== actor || !samePlayers(entry.players)) changed();
          const approval = await entry.signer.approve(entry.grant, local);
          check(at);
          if (approval.until <= Date.now()) throw new AppError("Direct approval expired. Approve again.");
          return approval;
        },
      });
    },
  };
}
