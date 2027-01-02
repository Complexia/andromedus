import { AppError, getFunctionPath, mutation, type FunctionReference, type MutationCtx, type QueryCtx } from "./functions.js";
import { batchAddress, checkGame, directBatchRoom, directRounds, match, readPage, replayRounds,
  type DirectGame, type DirectProposal } from "./direct-sessions.js";
import { encode, type DirectGrant, type SessionBridge, type SignedSlot } from "./session-codec.js";
import { v } from "./values.js";

const utf8 = new TextEncoder();
const keyType = { name: "ECDSA", namedCurve: "P-256" };
const algorithm = { name: "ECDSA", hash: "SHA-256" };
const maxRooms = 64;
const maxTurns = 36 * 1024;
const maxWire = 63 * 1024;
const maxExpanded = 256 * 1024;
const rawKey = /^[A-Za-z0-9_-]{87}$/;
const tag = /^[A-Za-z0-9_-]{43}$/;
const signature = /^[A-Za-z0-9_-]{86}$/;
type Seat = [key: string, expiresAt: number, proof: string, until: number, signature: string];
type Row = [slot: number, transcript: string, a: Seat, b: Seat];
export type DirectApproval = DirectGrant & { room: string; until: number; signature: string };
export type DirectSubmission = { proposal: DirectProposal; approvals: readonly DirectApproval[] };
export type DirectPacket = { group: string; payload: string };
export type DirectAcknowledgment = { committed: string[]; rejected: string[] };

function invalid(): never { throw new AppError("Invalid signed session packet."); }
function tooLarge(): never { throw new AppError("Split the signed session packet.", { code: "payload_too_large" }); }
function unavailable(): never { throw new AppError("Upgrade the session runtime.", { code: "unavailable" }); }

function base64(bytes: Uint8Array) {
  let raw = "";
  for (let i = 0; i < bytes.length; i += 8192) raw += String.fromCharCode(...bytes.subarray(i, i + 8192));
  return btoa(raw).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
function bytes(value: string) {
  const data = atob(value.replace(/-/g, "+").replace(/_/g, "/"));
  const out = new Uint8Array(data.length);
  for (let i = 0; i < data.length; i++) out[i] = data.charCodeAt(i);
  if (base64(out) !== value) invalid();
  return out;
}

function cryptoApi(subtle?: SubtleCrypto) {
  const api = subtle ?? globalThis.crypto?.subtle;
  if (!api) throw new AppError("Web Crypto is required to sign direct games.", { code: "unavailable" });
  return api;
}

async function importKey(api: SubtleCrypto, key: string) {
  if (typeof key !== "string" || !rawKey.test(key)) invalid();
  const data = bytes(key);
  if (data.length !== 65 || data[0] !== 4) invalid();
  return api.importKey("raw", data, keyType, false, ["verify"]);
}

function message(proof: string, actor: string, until: number, p: Omit<DirectProposal, "actor">) {
  // The platform's proof binds the player, key, expiry, project, hub and handler.
  return utf8.encode(JSON.stringify(["andromedus/direct/approve/v1", proof, actor, until,
    p.room, p.version, p.players, p.transcript]));
}

/** Generate a device signer. Only the public key needs to leave this process. */
export async function createDirectSigner(subtle?: SubtleCrypto) {
  const api = cryptoApi(subtle);
  const keys = await api.generateKey(keyType, false, ["sign", "verify"]);
  const publicKey = base64(new Uint8Array(await api.exportKey("raw", keys.publicKey)));
  return {
    publicKey,
    /** Approve your own sealed proposal. Never sign a transcript supplied by a collector. */
    async approve(grant: DirectGrant, proposal: DirectProposal): Promise<DirectApproval> {
      const { actor, expiresAt, proof } = grant;
      const now = Date.now();
      if (grant.publicKey !== publicKey || actor !== proposal.actor || !tag.test(proof) ||
          !Number.isSafeInteger(expiresAt) || expiresAt <= now ||
          !batchAddress(proposal.room) || !match(proposal.room, proposal.players).players.includes(actor))
        throw new AppError("Register this device for the current player and room before approving.");
      checkGame(proposal);
      encode(proposal, 48 * 1024);
      directRounds(proposal.transcript);
      const until = Math.min(expiresAt, now + 60_000);
      const room = proposal.room;
      const data = message(proof, actor, until, proposal);
      const sig = await api.sign(algorithm, keys.privateKey, data);
      return { room, actor, publicKey, expiresAt, proof, until, signature: base64(new Uint8Array(sig)) };
    },
  };
}

function services(ctx: MutationCtx) {
  return (ctx as MutationCtx & { __session?: SessionBridge }).__session ?? unavailable();
}

/** Call inside an authenticated join. Pass a server-selected settlement handler. */
export async function grantDirectKey(ctx: MutationCtx, publicKey: string,
  handler: FunctionReference<"mutation", any, any, any> | string): Promise<DirectGrant> {
  ctx.auth.requireUser();
  const bridge = services(ctx);
  if (!bridge.grant) unavailable();
  try { await importKey(cryptoApi(bridge.subtle), publicKey); }
  catch { throw new AppError("Invalid direct session public key."); }
  return bridge.grant(getFunctionPath(handler), publicKey);
}

function seat(approval: DirectApproval): Seat {
  return [approval.publicKey, approval.expiresAt, approval.proof, approval.until, approval.signature];
}

function checkSeat(value: unknown): value is Seat {
  return Array.isArray(value) && value.length === 5 &&
    typeof value[0] === "string" && rawKey.test(value[0]) && Number.isSafeInteger(value[1]) &&
    typeof value[2] === "string" && tag.test(value[2]) && Number.isSafeInteger(value[3]) &&
    typeof value[4] === "string" && signature.test(value[4]);
}

// Frame entire rows, never fragments of a replay. The transport uses a
// self-describing prefix and can stay uncompressed on older clients.
async function pack(group: string, rows: Row[], compress: boolean, output: DirectPacket[]): Promise<void> {
  const json = JSON.stringify(rows);
  const raw = utf8.encode(json);
  if (raw.length <= maxExpanded) {
    let payload = "j" + json;
    if (compress && typeof CompressionStream !== "undefined" && raw.length >= 2048) {
      const stream = new Response(raw).body!.pipeThrough(new CompressionStream("gzip"));
      const compressed = "z" + base64(new Uint8Array(await new Response(stream).arrayBuffer()));
      if (compressed.length < utf8.encode(JSON.stringify(payload)).length) payload = compressed;
    }
    if (utf8.encode(JSON.stringify({ group, payload })).length <= maxWire) {
      output.push({ group, payload });
      return;
    }
  }
  if (rows.length === 1) tooLarge();
  const half = Math.ceil(rows.length / 2);
  await pack(group, rows.slice(0, half), compress, output);
  await pack(group, rows.slice(half), compress, output);
}

/** One authenticated mutation per packet. Split automatically by group, size and replay work. */
export async function packDirectApprovals(matches: readonly DirectSubmission[],
  options: { maxMatches?: number; maxInputs?: number; compress?: boolean } = {}): Promise<DirectPacket[]> {
  const cap = options.maxMatches ?? maxRooms;
  const turns = options.maxInputs ?? maxTurns;
  if (!Number.isInteger(cap) || cap < 1 || cap > maxRooms || !Number.isInteger(turns) ||
      turns < 1 || turns > maxTurns || !matches.length || matches.length > 256) invalid();
  const seen = new Set<string>();
  const groups = new Map<string, { rows: Row[]; count: number; size: number }>();
  const output: DirectPacket[] = [];
  for (const { proposal, approvals } of matches) {
    const { room, transcript, players } = proposal;
    const address = batchAddress(room);
    if (!address || seen.has(room) || approvals.length !== 2) invalid();
    seen.add(room);
    match(room, players);
    const ordered = players.map(id => approvals.find(a => a.actor === id));
    const [a, b] = ordered;
    if (!a || !b || a.room !== room || b.room !== room || a.publicKey === b.publicKey ||
        !checkSeat(seat(a)) || !checkSeat(seat(b))) invalid();
    encode(proposal, 48 * 1024);
    const { count } = directRounds(transcript);
    if (count > turns) tooLarge();
    const group = address.id.slice(1);
    const row: Row = [address.slot, transcript, seat(a), seat(b)];
    const size = utf8.encode(JSON.stringify(row)).length + 1;
    let current = groups.get(group);
    if (current && (current.rows.length >= cap || current.count + count > turns ||
        current.size + size > maxExpanded)) {
      await pack(group, current.rows, options.compress !== false, output);
      current = undefined;
    }
    if (!current) groups.set(group, current = { rows: [], count: 0, size: 1 });
    current.rows.push(row);
    current.count += count;
    current.size += size;
  }
  for (const [group, current] of groups) await pack(group, current.rows, options.compress !== false, output);
  return output;
}

async function decompress(value: string) {
  const compressed = bytes(value);
  // Feed small slices and enforce the expanded limit while reading.
  let offset = 0;
  const input = new ReadableStream<Uint8Array<ArrayBuffer>>({
    pull(controller) {
      if (offset >= compressed.length) return controller.close();
      controller.enqueue(compressed.subarray(offset, offset + 1024));
      offset += 1024;
    },
  });
  const reader = input.pipeThrough(new DecompressionStream("gzip")).getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let text = "", total = 0;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) return text + decoder.decode();
      if ((total += value.byteLength) > maxExpanded) tooLarge();
      text += decoder.decode(value, { stream: true });
    }
  } finally { await reader.cancel().catch(() => {}); }
}

async function unpack(packet: DirectPacket) {
  if (packet.payload.length > maxWire || utf8.encode(JSON.stringify(packet)).length > maxWire) tooLarge();
  let rows: unknown;
  try {
    const data = packet.payload.slice(1);
    rows = JSON.parse(packet.payload[0] === "j" ? data : packet.payload[0] === "z" ? await decompress(data) : invalid());
  } catch (e) {
    if (e instanceof AppError) throw e;
    invalid();
  }
  if (!Array.isArray(rows) || !rows.length || rows.length > maxRooms) invalid();
  const seen = new Set<number>();
  let turns = 0;
  return rows.map((row: Row) => {
    if (!Array.isArray(row) || row.length !== 4) invalid();
    const [slot, transcript, a, b] = row;
    const room = directBatchRoom(packet.group, slot);
    if (seen.has(slot)) invalid();
    seen.add(slot);
    const denied = { slot, room, data: null };
    if (typeof transcript !== "string" || !checkSeat(a) || !checkSeat(b) ||
        utf8.encode(transcript).length > 48 * 1024) return denied;
    let replay;
    try { replay = directRounds(transcript); } catch { return denied; }
    const { rounds, count } = replay;
    if ((turns += count) > maxTurns) tooLarge();
    return { slot, room, data: { transcript, rounds, a, b } };
  });
}

type SignedRules<S, I, R> = DirectGame<S, I> & {
  /** Assign each room to exactly one hub. Defaults to global. */
  hub?(room: string): string;
  /** Check the collector and look up each current roster in room order. Return null to deny a room. */
  rosters(ctx: Pick<QueryCtx, "db" | "auth" | "env">, rooms: readonly string[]):
    readonly (readonly string[] | null)[] | Promise<readonly (readonly string[] | null)[]>;
  result(state: S, round: Parameters<DirectGame<S, I>["initial"]>[0]): R;
  maxWaitMs?: number;
  commit?: never;
};

function grant(actor: string, [publicKey, expiresAt, proof]: Seat): DirectGrant {
  return { actor, publicKey, expiresAt, proof };
}

async function verified(api: SubtleCrypto, seat: Seat, actor: string, proposal: Omit<DirectProposal, "actor">) {
  return api.verify(algorithm, await importKey(api, seat[0]), bytes(seat[4]),
    message(seat[2], actor, seat[3], proposal));
}

async function saveLocal(ctx: MutationCtx, group: string, slots: SignedSlot[]): Promise<DirectAcknowledgment> {
  const id = ":" + group;
  const stored = await readPage(ctx.db, id);
  const page = stored ?? [];
  const ack: DirectAcknowledgment = { committed: [], rejected: [] };
  let dirty = false;
  for (const { slot, entry, until } of slots) {
    const room = directBatchRoom(group, slot);
    const previous = page[slot];
    if (!entry || !until || until <= Date.now() || (previous && JSON.stringify(previous) !== JSON.stringify(entry))) {
      ack.rejected.push(room);
      continue;
    }
    if (!previous) { page[slot] = entry; dirty = true; }
    ack.committed.push(room);
  }
  if (dirty) {
    const checkpoint = JSON.stringify(page);
    if (stored) await ctx.db.replace("sessionReceipts", id, { checkpoint });
    else await ctx.db.insert("sessionReceipts", { _id: id, checkpoint });
  }
  return ack;
}

/** Verify both device approvals, replay each eligible room, and save only server projections. */
export function defineSignedDirectSettlement<S, I, R>(rules: SignedRules<S, I, R>) {
  checkGame(rules);
  const waitMs = rules.maxWaitMs ?? 25;
  if (rules.commit || !Number.isInteger(waitMs) || waitMs < 1 || waitMs > 2000)
    throw new AppError("Signed settlement requires a 1–2000 ms window and no commit callback.");
  return mutation({
    args: { group: v.string(), payload: v.string() },
    handler: async (ctx, packet): Promise<DirectAcknowledgment> => {
      ctx.auth.requireUser();
      const bridge = services(ctx);
      if (!bridge.verify) unavailable();
      const rows = await unpack(packet);
      const rosters = await rules.rosters({ db: ctx.db, auth: ctx.auth, env: ctx.env }, rows.map(row => row.room));
      if (rosters.length !== rows.length) invalid();
      const players = rows.map(({ room }, i) => {
        const roster = rosters[i];
        return roster ? match(room, roster).players : null;
      });
      const grants = rows.flatMap(({ data }, i) => {
        const p = players[i];
        return p && data ? [grant(p[0], data.a), grant(p[1], data.b)] : [null, null];
      });
      const frame = await bridge.verify(grants);
      const api = cryptoApi(bridge.subtle);
      const slots: SignedSlot[] = [];
      for (const [i, { slot, room, data }] of rows.entries()) {
        const p = players[i];
        const item: SignedSlot = { slot };
        slots.push(item);
        if (!p || !data || !frame.valid[i * 2] || !frame.valid[i * 2 + 1] ||
            (rules.hub?.(room) ?? "global") !== frame.hub) continue;
        const { transcript, rounds, a, b } = data;
        const until = Math.min(a[3], b[3]);
        if (a[0] === b[0] || until <= frame.now || a[3] > a[1] || b[3] > b[1] ||
            Math.max(a[3], b[3]) > frame.now + 90_000) continue;
        const proposal = { room, players: [...p], version: rules.version, transcript };
        try {
          // Match the individual proposal limit, including player IDs and JSON escaping.
          encode({ ...proposal, actor: p[0] }, 48 * 1024);
          encode({ ...proposal, actor: p[1] }, 48 * 1024);
          const [left, right] = await Promise.all([verified(api, a, p[0], proposal), verified(api, b, p[1], proposal)]);
          if (!left || !right) continue;
          const group = match(room, p);
          const results = replayRounds(rules, group, rounds).map((state, j) =>
            rules.result(state, { ...group, round: j + 1 }));
          // Independent of signature randomness and expiry. A freshly signed
          // retry after reconnecting still names the same immutable receipt.
          const claim = JSON.stringify(["andromedus/direct/receipt/v1", frame.projectId, frame.hub,
            frame.path, room, rules.version, p, transcript]);
          const fingerprint = bridge.digest ? bridge.digest(claim) :
            Array.from(new Uint8Array(await api.digest("SHA-256", utf8.encode(claim))),
              b => b.toString(16).padStart(2, "0")).join("");
          encode(encode([fingerprint, results], 240), 240);
          item.entry = [fingerprint, results];
          item.until = until;
        } catch {
          // A malformed key, invalid move or oversized result only rejects this room.
        }
      }
      if (!bridge.collect) return saveLocal(ctx, packet.group, slots);
      await bridge.collect(packet.group, waitMs, slots);
      // The hub replaces this private placeholder after the synchronous commit.
      return { committed: [], rejected: [] };
    },
  });
}
