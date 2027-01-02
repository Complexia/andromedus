import { AppError, mutation, type MutationCtx, type QueryCtx } from "./functions.js";
import { defineTable } from "./schema.js";
import { encode, type SessionBridge } from "./session-codec.js";
import { v, type Id, type Validator } from "./values.js";

type Match = Readonly<{ room: string; players: readonly [string, string] }>;
type Round = Match & { readonly round: number };
type Turn = Round & { actor: string };

/** Deterministic, untimed rules shared by both peers and the settlement mutation. */
export interface DirectGame<State, Input> {
  version: string;
  input: Validator<Input>;
  /** Peers have no trusted clock. Use defineSession for timed rules. */
  step?: never;
  initial(round: Round): State;
  apply(state: State, input: Input, turn: Turn): State;
  finished(state: State, round: Round): boolean;
}

export type DirectProposal = {
  room: string;
  version: string;
  actor: string;
  players: string[];
  transcript: string;
};
export type DirectReceipt<State> =
  | { status: "pending"; until: number }
  | { status: "committed"; results: State[] };

const MAX_TURNS = 8192;
const MAX_ROUNDS = 32;
const MAX_INPUT = 2048;
const MAX_STATE = 15_360;
const MAX_PROPOSAL = 48 * 1024;
const MAX_PACKET = 4096;
const APPROVAL_MS = 30_000;

// The colon is outside the original room alphabet. Neither a match nor
// its page can alias a room from the single-receipt API.
export function batchAddress(room: string) {
  const parsed = /^([a-zA-Z0-9_-]{1,92}):(0|[1-9]\d{0,2})$/.exec(room);
  if (parsed && Number(parsed[2]) < 256) return { id: ":" + parsed[1], slot: Number(parsed[2]) };
}

/** Assign a permanent, unique position within a group on one hub. */
export function directBatchRoom(group: string, slot: number): string {
  if (typeof group !== "string" || !/^[a-zA-Z0-9_-]{1,92}$/.test(group) ||
      !Number.isInteger(slot) || slot < 0 || slot >= 256)
    throw new AppError("Expected a batch ID and a slot from 0 to 255.");
  return group + ":" + slot;
}

export function match(room: string, players: readonly string[]): Match {
  if (typeof room !== "string" || (!/^[a-zA-Z0-9_-]{1,96}$/.test(room) && !batchAddress(room)) ||
      !Array.isArray(players) || players.length !== 2 || players[0] === players[1] ||
      [players[0], players[1]].some(id => typeof id !== "string" || !id || id.length > 256))
    throw new AppError("Expected a room ID and two distinct players.");
  return Object.freeze({ room, players: Object.freeze([players[0]!, players[1]!] as const) });
}

export function checkGame({ version, step }: { version: string; step?: never }) {
  if (step !== undefined) throw new AppError("Direct games must be untimed.");
  if (typeof version !== "string" || !/^[\w.-]{1,64}$/.test(version)) throw new AppError("Invalid rules version.");
}

function conflict(): never {
  throw new AppError("Direct session disagreement. Reconcile with the other player.", { code: "conflict" });
}

function validated<I>(validator: Validator<I>, input: unknown): I {
  const parsed = validator.safeParse(input);
  if (!parsed.ok) throw new AppError("Invalid direct session input.");
  return parsed.value;
}

function copy<S>(value: S): S {
  return JSON.parse(encode(value, MAX_STATE));
}

type Event = { seat: 0 | 1; clock: number; input: string };

/**
 * Send the string returned by push() or seal() to the other peer on a
 * reliable, ordered channel. No connections, timers or writes are implicit.
 * A sealed result is still local until the settlement mutation commits.
 */
export function createDirectSession<S, I>(
  game: DirectGame<S, I>,
  options: {
    room: string;
    players: readonly string[];
    actor: string;
    /** Discard confirmed history for long practice sessions with no cloud save. */
    ephemeral?: boolean;
  },
) {
  const { room, actor, ephemeral = false } = options;
  const { version } = game;
  checkGame(game);
  const group = match(room, options.players);
  if (!group.players.includes(actor)) throw new AppError("Unknown player.");
  const me = group.players[0] === actor ? 0 : 1;
  const peer = me === 0 ? 1 : 0;
  const rounds: unknown[][] = [];
  let count = 0;
  let round: Round = Object.freeze({ ...group, round: 1 });
  // Encoded snapshots cannot be mutated by an application reducer or view.
  // Parse once on the way in and serialize once on the way out.
  let state = encode(game.initial(round), MAX_STATE);
  let events: Event[] = [];
  let clocks: [number, number] = [0, 0];
  let serial: [number, number] = [0, 0];
  let localSeal = false, remoteSeal = false;
  let end = 0;
  // Rewind only the affected suffix when two players edit concurrently.
  // A fixed number of bounded snapshots avoids cloning an entire history.
  const stride = 64;
  let anchors = [state];

  function add(event: Event) {
    if (count >= MAX_TURNS) throw new AppError("Direct session input limit reached.");
    let index = events.length;
    while (index > 0) {
      const prev = events[index - 1]!;
      if (prev.clock < event.clock || (prev.clock === event.clock && prev.seat < event.seat)) break;
      index--;
    }
    // The first terminal event wins. Retain crossed inputs until both
    // senders seal, since an earlier remote event can change that prefix.
    const append = index === events.length || (end !== 0 && index >= end);
    const from = append ? index : index - (index % stride);
    let next: S = JSON.parse(append ? state : anchors[from / stride]!);
    let terminal = append ? end : 0;
    const pending: string[] = [];
    events.splice(index, 0, event);
    try {
      for (let i = from; i < events.length && !terminal; i++) {
        const e = events[i]!;
        const input = validated(game.input, JSON.parse(e.input));
        next = game.apply(next, input, { ...round, actor: group.players[e.seat] });
        if (game.finished(next, round)) terminal = i + 1;
        else if ((i + 1) % stride === 0) pending.push(encode(next, MAX_STATE));
      }
      state = encode(next, MAX_STATE);
    } catch (error) {
      events.splice(index, 1);
      throw error;
    }
    if (!append) anchors.length = from / stride + 1;
    anchors.push(...pending);
    end = terminal;
    clocks[event.seat] = event.clock;
    serial[event.seat]++;
    count++;
    // Ordered senders can never insert before either sender's latest clock
    // once both have reached it. Keep only the possibly reorderable suffix.
    if (ephemeral && !end && events.length >= stride) {
      const confirmed = Math.min(...clocks);
      while (events.length >= stride && events[stride - 1]!.clock <= confirmed) {
        events.splice(0, stride);
        anchors.shift();
        count -= stride;
      }
    }
  }

  function tape() {
    const result: unknown[] = [];
    for (let i = 0; i < end; i++) {
      const e = events[i]!;
      result.push(e.seat, JSON.parse(e.input));
    }
    return result;
  }

  // A predicted finish can disappear when an earlier, concurrent input
  // arrives. Exchange a barrier even then. Once both senders pause, either
  // the common prefix is terminal or both can safely resume the round.
  function mark(seat: 0 | 1) {
    serial[seat]++;
    if (seat === me) localSeal = true;
    else remoteSeal = true;
    if (localSeal && remoteSeal && !end) {
      localSeal = remoteSeal = false;
      if (ephemeral) {
        events = [];
        anchors = [state];
        count = 0;
      }
    }
  }

  // An idle peer supplies no clock progress. Use the same ordered barrier
  // to confirm an occasional one-way burst without retaining it forever.
  function needsSeal() {
    return !localSeal && (!!end || remoteSeal || (ephemeral && events.length >= 512));
  }

  function sealed() {
    return Boolean(localSeal && remoteSeal && end);
  }

  return {
    get state(): S { return JSON.parse(state); },
    get round() { return round.round; },
    get finished() { return !!end; },
    get sealed() { return sealed(); },
    get needsSeal() { return needsSeal(); },
    get paused() { return localSeal || needsSeal(); },
    push(input: I) {
      if (localSeal || needsSeal()) throw new AppError("Round paused for confirmation.");
      const clock = Math.max(...clocks) + 1;
      const raw = encode(input, MAX_INPUT);
      const wire = encode([room, version, round.round, me, serial[me] + 1, clock, JSON.parse(raw)], MAX_PACKET);
      add({ seat: me, clock, input: raw });
      return wire;
    },
    seal() {
      if (!needsSeal()) throw new AppError("No confirmation needed.");
      mark(me);
      return JSON.stringify([room, version, round.round, me, serial[me]]);
    },
    receive(wire: string) {
      if (typeof wire !== "string" || wire.length > MAX_PACKET || remoteSeal) conflict();
      let frame;
      try { frame = JSON.parse(wire); } catch { conflict(); }
      if (!Array.isArray(frame) || frame[0] !== room || frame[1] !== version ||
          frame[2] !== round.round || frame[3] !== peer || frame[4] !== serial[peer] + 1) conflict();
      if (frame.length === 5) {
        mark(peer);
        return;
      }
      const clock = frame[5];
      if (frame.length !== 7 || !Number.isSafeInteger(clock) || clock <= clocks[peer] ||
          clock > Math.max(...clocks) + 1) conflict();
      const input = encode(frame[6], MAX_INPUT);
      add({ seat: peer, clock, input });
    },
    nextRound() {
      if (!sealed()) throw new AppError("Wait for both players to seal the round.");
      if (!ephemeral && (round.round >= MAX_ROUNDS || count >= MAX_TURNS)) throw new AppError("Start a new series.");
      const another = Object.freeze({ ...group, round: round.round + 1 });
      const initial = encode(game.initial(another), MAX_STATE);
      if (ephemeral) count = 0;
      else rounds.push(tape());
      round = another;
      state = initial;
      anchors = [state];
      events = [];
      clocks = [0, 0];
      serial = [0, 0];
      localSeal = remoteSeal = false;
      end = 0;
    },
    proposal(): DirectProposal {
      if (ephemeral) throw new AppError("Ephemeral sessions discard replay history.");
      if (!sealed()) throw new AppError("Wait for both players to seal the round.");
      const transcript = encode([...rounds, tape()], MAX_PROPOSAL);
      const proposal = { room, actor, version, players: [...group.players], transcript };
      encode(proposal, MAX_PROPOSAL);
      return proposal;
    },
  };
}

type DirectSettlement<S, I, Result> = DirectGame<S, I> & {
  /** Authenticate the room and return the same ordered roster for both approvals. */
  players(ctx: Pick<QueryCtx, "auth" | "db" | "env">, room: string): readonly string[] | Promise<readonly string[]>;
  hub?(room: string): string;
  /** Keep only the public outcome (for example, a score) in the durable receipt. */
  result?(state: S, round: Round): Result;
} & ({
  /** Pack small receipts from independent rooms. No per-room writes or rewards. */
  batch: { maxWaitMs?: number };
  commit?: never;
} | {
  batch?: never;
  /** Runs once in the transaction that inserts the final receipt. */
  commit?(db: MutationCtx["db"], results: readonly Result[], match: Match): void | Promise<void>;
});

export function directRounds(text: string) {
  let rounds: unknown;
  try { rounds = JSON.parse(text); } catch { throw new AppError("Expected a direct session transcript."); }
  if (!Array.isArray(rounds) || !rounds.length || rounds.length > MAX_ROUNDS)
    throw new AppError("Invalid round count.");
  let count = 0;
  for (const entries of rounds) {
    if (!Array.isArray(entries) || !entries.length || entries.length % 2 ||
        (count += entries.length / 2) > MAX_TURNS)
      throw new AppError("Invalid direct session length.");
  }
  return { rounds: rounds as unknown[][], count };
}

export function replayRounds<S, I>(game: DirectGame<S, I>, group: Match, rounds: unknown[][]): S[] {
  return rounds.map((entries, index) => {
    const round = Object.freeze({ ...group, round: index + 1 });
    let state = game.initial(round);
    for (let i = 0; i < entries.length; i += 2) {
      const seat: unknown = entries[i];
      if (seat !== 0 && seat !== 1) throw new AppError("Unknown player.");
      const raw = entries[i + 1];
      if (typeof raw === "number") {
        if (!Number.isFinite(raw)) throw new AppError("Invalid direct session input.");
      } else if (typeof raw !== "boolean") encode(raw, MAX_INPUT);
      const input = validated(game.input, raw);
      state = game.apply(state, input, { ...round, actor: group.players[seat] });
      if (game.finished(state, round) !== (i + 2 === entries.length))
        throw new AppError("The transcript must stop at the first terminal input.");
    }
    return copy(state);
  });
}

/** Rebuild a portable local replay. This does not authenticate the players. */
export function replayDirectSession<S, I>(game: DirectGame<S, I>, proposal: DirectProposal): S[] {
  checkGame(game);
  encode(proposal, MAX_PROPOSAL);
  const group = match(proposal.room, proposal.players);
  if (proposal.version !== game.version || !group.players.includes(proposal.actor) ||
      typeof proposal.transcript !== "string") conflict();
  return replayRounds(game, group, directRounds(proposal.transcript).rounds);
}

/** One immutable receipt per room. Batched rooms share a row keyed by group. */
export function directReceiptTable() {
  return defineTable({ checkpoint: v.string() }).clustered(["_id"]);
}

type Page = ([string, unknown[]] | null)[];

export async function readPage(db: QueryCtx["db"], id: string): Promise<Page | null> {
  // A projected null on a missing row must not look like a direct get()
  // subscription. Even the first insert must only invalidate this query,
  // never send other rooms' results as a raw row delta.
  const [row] = await db.query("sessionReceipts").where({ _id: id as Id<"sessionReceipts"> }).take(1);
  if (!row) return null;
  const page = JSON.parse(String(row.checkpoint));
  if (!Array.isArray(page) || page.length > 256) throw new AppError("Invalid batch checkpoint.");
  return page;
}

/** Call from a backend query after checking access to this specific room. */
export async function directBatchResult<Result = unknown>(db: QueryCtx["db"], room: string): Promise<Result[] | null> {
  const address = batchAddress(room);
  if (!address) throw new AppError("Expected a batched room.");
  const page = await readPage(db, address.id);
  return (page?.[address.slot]?.[1] as Result[] | undefined) ?? null;
}

/**
 * Each player submits their own identical transcript under their own identity.
 * One transient approval and one atomic commit per series. This proves agreement
 * and a valid replay only. No timing, human play or anti-collusion guarantee.
 */
export function defineDirectSettlement<S, I, Result = S>(rules: DirectSettlement<S, I, Result>) {
  checkGame(rules);
  const waitMs = rules.batch ? rules.batch.maxWaitMs ?? 25 : undefined;
  if (waitMs !== undefined && (!Number.isInteger(waitMs) || waitMs < 1 || waitMs > 2000 || rules.commit))
    throw new AppError("Batched settlement requires a 1–2000 ms window and no commit callback.");
  return mutation({
    args: { room: v.string(), actor: v.string(), players: v.array(v.string()), version: v.string(), transcript: v.string() },
    handler: async (ctx, args): Promise<DirectReceipt<Result>> => {
      const { room, version, players, transcript } = args;
      const actor = ctx.auth.requireUser().id;
      if (actor !== args.actor) throw new AppError("Session identity changed", { code: "forbidden" });
      if (version !== rules.version) conflict();
      encode(args, MAX_PROPOSAL);
      const group = match(room, players);
      const address = batchAddress(room);
      if (!!address !== (waitMs !== undefined)) throw new AppError("Wrong settlement mode for this room.");
      const roster = await rules.players(ctx, room);
      if (!group.players.includes(actor) || roster.length !== 2 || roster[0] !== players[0] || roster[1] !== players[1])
        throw new AppError("Session membership required", { code: "forbidden" });
      const bridge = (ctx as MutationCtx & { __session?: SessionBridge }).__session;
      if (!bridge) throw new AppError("Upgrade the session runtime", { code: "unavailable" });
      const expectedHub = rules.hub?.(room) ?? "global";
      const { path, hub, now, data, slot } = await bridge.read(room, expectedHub, address ? "batch" : true);
      if (hub !== expectedHub) throw new AppError("Connect to the assigned session hub", { code: "forbidden" });
      // The digest is a compact equality check. Only the runtime can grant
      // approval for a seat, and the final caller must provide the full replay.
      const claim = JSON.stringify([path, hub, room, version, players, transcript]);
      const fingerprint = bridge.digest ? bridge.digest(claim) :
        Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(claim))),
          b => b.toString(16).padStart(2, "0")).join("");
      // The hosted runtime returns only this room's slot. Local dev already
      // serializes mutations inside a transaction and merges the page there.
      const page = address && slot === undefined ? await readPage(ctx.db, address.id) : null;
      if (address) {
        const saved = slot ?? page?.[address.slot];
        if (saved) {
          if (saved[0] !== fingerprint) conflict();
          return { status: "committed", results: saved[1] as Result[] };
        }
      } else {
        const row = await ctx.db.get("sessionReceipts", room);
        if (row) {
          const receipt = JSON.parse(String(row.checkpoint));
          if (receipt.fingerprint !== fingerprint) conflict();
          return { status: "committed", results: receipt.results };
        }
      }
      if (!data) {
        const until = now + APPROVAL_MS;
        await bridge.write(encode({ actor, fingerprint, until }, MAX_STATE), until);
        return { status: "pending", until };
      }
      const pending = JSON.parse(data);
      if (pending.fingerprint !== fingerprint || pending.until <= now || !players.includes(pending.actor)) conflict();
      if (pending.actor === actor) return { status: "pending", until: pending.until };
      const states = replayRounds(rules, group, directRounds(transcript).rounds);
      const results = states.map((state, i) => rules.result
        ? rules.result(state, { ...group, round: i + 1 })
        : state as unknown as Result);
      if (address) {
        // Include escaping in the enclosing checkpoint string. Even 256 full
        // slots must fit a 64 KiB database operation, including its envelope.
        encode(encode([fingerprint, results], 240), 240);
        if (slot === undefined) {
          const slots = page ?? [];
          slots[address.slot] = [fingerprint, results];
          const checkpoint = JSON.stringify(slots);
          if (page) await ctx.db.replace("sessionReceipts", address.id, { checkpoint });
          else await ctx.db.insert("sessionReceipts", { _id: address.id, checkpoint });
        }
      } else {
        const checkpoint = encode({ fingerprint, results }, MAX_STATE);
        await ctx.db.insert("sessionReceipts", { _id: room, checkpoint });
        await rules.commit?.(ctx.db, copy(results), group);
      }
      await bridge.write(null, pending.until, waitMs);
      return { status: "committed", results };
    },
  });
}
