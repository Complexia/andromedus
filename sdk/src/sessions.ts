import type { AndromedusClient } from "./client.js";
import { AppError, mutation, type FunctionReference, type MutationCtx, type QueryCtx } from "./functions.js";
import { defineTable } from "./schema.js";
import { v, type Validator } from "./values.js";

/** Include as `sessions: sessionTable()` in the application schema. */
export function sessionTable() {
  return defineTable({
    path: v.string(),
    room: v.string(),
    version: v.string(),
    epoch: v.number(),
    expiresAt: v.number(),
    finished: v.boolean(),
    checkpoint: v.string(),
  }).uniqueIndex("by_session", ["path", "room"]);
}

type Room = { room: string; players: readonly string[] };
type Clock = Room & { tick: number };
type MaybePromise<T> = T | Promise<T>;
export interface SessionRules<State, Input> {
  version: string;
  input: Validator<Input>;
  /** Pin each room to one hub for its entire lifetime. Defaults to global. */
  hub?(room: string): string;
  /** Called for each request. Return the trusted roster or deny access. */
  players(ctx: Pick<QueryCtx, "auth" | "db" | "env">, room: string): MaybePromise<readonly string[]>;
  initial(room: Room): State;
  apply(state: State, input: Input, turn: Clock & { actor: string }): State;
  /** Fixed steps of server time. Catch-up is bounded and runs only on demand. */
  step?(state: State, clock: Clock): State;
  finished(state: State, clock: Clock): boolean;
  /** DB writes here commit atomically with the terminal checkpoint. */
  commit?(db: MutationCtx["db"], state: State, clock: Clock): MaybePromise<void>;
  hz?: number;
  lifetimeMs?: number;
  checkpointMs?: number;
  /** Accept groups of ordered inputs (2–32) for untimed reducers only. */
  maxBatch?: number;
  /** "finish" allows losing the entire active round on restart. */
  checkpointEvery?: number | "finish";
  /** Untimed reducers only. During continuous edits, defer ordinary
   * checkpoints up to these explicit recovery limits. */
  adaptiveCheckpoint?: { maxEdits: number; maxMs: number };
}

interface Frame<S> {
  players: string[];
  state: S;
  tick: number;
  revision: number;
  seq: number[];
  credit: number[];
  at: number[];
  clock: number;
  savedAt: number;
  savedRevision: number;
  lastEdit?: number;
}

interface Bridge {
  read(room: string, expectedHub: string): Promise<{
    path: string; now: number; hub: string; data: string | null;
    rows?: Record<string, unknown>[];
  }>;
  write(data: string | null, until: number): Promise<void>;
}

const encoder = new TextEncoder();
const serialize = (value: unknown, max: number) => {
  const data = JSON.stringify(value, (_, x) => {
    if (
      (typeof x === "number" && !Number.isFinite(x)) ||
      ["undefined", "function", "symbol", "bigint"].includes(typeof x)
    )
      throw new AppError("Expected JSON session data");
    return x;
  });
  const bytes = encoder.encode(data).length;
  if (bytes > max)
    throw new AppError("Session payload too large", { code: "payload_too_large" });
  return { data, bytes };
};
const encode = (value: unknown, max: number) => serialize(value, max).data;
function range(n: number, min: number, max: number) {
  if (!Number.isSafeInteger(n) || n < min || n > max) throw new AppError("Invalid session limit");
  return n;
}
function stale(): never {
  throw new AppError("Session changed. Open again and reconcile with the returned snapshot.", {
    code: "conflict",
  });
}

/** Export directly from a backend module. The returned handler is a normal
 * authenticated mutation. Only the rules can produce state or finish a room. */
export function defineSession<S, I>(rules: SessionRules<S, I>) {
  const hz = range(rules.hz ?? 30, 1, 30);
  const lifetime = range(rules.lifetimeMs ?? 600_000, 1000, 3600_000);
  const interval = range(rules.checkpointMs ?? 5000, 100, 60_000);
  const finishOnly = rules.checkpointEvery === "finish";
  const every = rules.checkpointEvery === "finish" ? Infinity : range(rules.checkpointEvery ?? 128, 1, 1024);
  if (finishOnly && rules.checkpointMs !== undefined)
    throw Error("Cannot combine finish-only and timed checkpoints");
  const adaptive = rules.adaptiveCheckpoint;
  if (adaptive && (finishOnly || rules.step)) throw Error("Adaptive checkpoints require periodic, untimed sessions");
  const maxEdits = adaptive ? range(adaptive.maxEdits, every, 8192) : every;
  const maxMs = adaptive ? range(adaptive.maxMs, interval, 300_000) : interval;
  const maxBatch = range(rules.maxBatch ?? 1, 1, 32);
  if (maxBatch > 1 && rules.step) throw Error("Timed sessions require individual inputs");
  if (!/^[\w.-]{1,64}$/.test(rules.version)) throw Error("Invalid rules version");
  return mutation({
    args: {
      room: v.string(),
      version: v.string(),
      command: v.union(
        v.object({ type: v.literal("open") }),
        v.object({ type: v.literal("sync"), epoch: v.number() }),
        v.object({ type: v.literal("input"), epoch: v.number(), seq: v.number(), input: rules.input }),
        v.object({
          type: v.literal("batch"),
          epoch: v.number(),
          actor: v.string(),
          seq: v.number(),
          inputs: v.array(rules.input),
          start: v.optional(v.boolean()),
        }),
      ),
    },
    handler: async (ctx, { room, version, command }) => {
      const actor = ctx.auth.requireUser().id;
      if (!/^[a-zA-Z0-9_-]{1,96}$/.test(room)) throw new AppError("Invalid room");
      if (version !== rules.version) stale();
      if (command.type === "input") {
        range(command.seq, 1, Number.MAX_SAFE_INTEGER);
        encode(command.input, 2048);
      }
      if (command.type === "batch") {
        if (command.actor !== actor) throw new AppError("Session identity changed", { code: "forbidden" });
        if (maxBatch === 1) throw new AppError("Batching disabled");
        range(command.inputs.length, 1, maxBatch);
        range(command.seq, 1, Number.MAX_SAFE_INTEGER - command.inputs.length + 1);
        // Brackets and separators plus one serialization of each edit.
        let remaining = 8192 - (command.inputs.length + 1);
        for (const input of command.inputs) remaining -= serialize(input, Math.min(2048, remaining)).bytes;
      }
      const start = command.type === "batch" && command.start === true;
      if (start && (command.seq !== 1 || command.epoch !== 1)) stale();
      const members = [...(await rules.players(ctx, room))];
      if (!members.includes(actor)) throw new AppError("Session membership required", { code: "forbidden" });
      if (
        members.length > 32 ||
        members.some((p) => !p || typeof p !== "string") ||
        new Set(members).size !== members.length
      )
        throw new AppError("Invalid session roster");
      const bridge = (ctx as MutationCtx & { __session?: Bridge }).__session;
      if (!bridge) throw new AppError("Upgrade the session runtime", { code: "unavailable" });
      const expectedHub = rules.hub?.(room) ?? "global";
      const { path, hub, now, data, rows } = await bridge.read(room, expectedHub);
      if (hub !== expectedHub)
        throw new AppError("Connect to the assigned session hub", { code: "forbidden" });
      const row = rows ? rows[0] : await ctx.db.query("sessions").where({ path, room }).first();
      if (row && row.version !== version) stale();
      const expiresAt = row ? Number(row.expiresAt) : now + lifetime;
      const finished = Boolean(row?.finished);
      const expired = !finished && now >= expiresAt;
      const cached = data && row && !finished && !expired ? JSON.parse(data) : null;
      const warm = cached && cached.epoch === row?.epoch && cached.id === row?._id;
      const recovering = !!row && !warm && !finished && !expired;
      const epoch = row ? Number(row.epoch) + Number(recovering) : 1;
      if (start) {
        // A peer may already have started this fresh round. Never cross a
        // restart fence or reopen a terminal room with speculative inputs.
        if (epoch !== 1 || recovering || expired || finished) stale();
      } else if (command.type !== "open" && (!row || command.epoch !== epoch || recovering)) stale();
      const frame: Frame<S> = warm
        ? cached.frame
        : row
          ? JSON.parse(String(row.checkpoint))
          : {
              players: members,
              state: rules.initial({ room, players: members }),
              tick: 0,
              revision: 0,
              seq: members.map(() => 0),
              credit: members.map(() => 60),
              at: members.map(() => now),
              clock: now,
              savedAt: now,
              savedRevision: 0,
            };
      const index = frame.players.indexOf(actor);
      if (
        index < 0 ||
        members.length !== frame.players.length ||
        members.some((p) => !frame.players.includes(p))
      )
        stale();
      if (start && frame.seq[index] !== 0) stale();
      const snapshot = (status: "active" | "finished" | "expired") => ({
        status,
        version,
        epoch,
        expiresAt,
        state: frame.state,
        tick: frame.tick,
        revision: frame.revision,
        checkpoint: frame.savedRevision,
        lastSeq: frame.seq[index]!,
        ...(maxBatch > 1 ? { batch: { actor, limit: maxBatch, canStart: true } } : {}),
      });
      if (finished || expired) {
        if (data) await bridge.write(null, 0);
        return snapshot(finished ? "finished" : "expired");
      }
      // Debit all active commands, including sync, reconnect and duplicates.
      const elapsed = Math.max(0, now - frame.at[index]!);
      const tokens = Math.min(60, frame.credit[index]! + elapsed * 0.03);
      const debit = command.type === "batch" ? command.inputs.length : 1;
      if (tokens < debit) throw new AppError("Session rate exceeded", { code: "limit_exceeded" });
      frame.credit[index] = tokens - debit;
      frame.at[index] = now;
      const clock = { room, players: frame.players, tick: frame.tick };
      let done = false;
      // Crash recovery resumes at the durable simulation time. Never run a
      // previous player's controls across an unobserved offline interval.
      if (recovering) frame.clock = now;
      if (rules.step) {
        const due = Math.floor(((now - frame.clock) * hz) / 1000);
        for (let i = 0; i < Math.min(120, due) && !done; i++) {
          clock.tick = ++frame.tick;
          frame.state = rules.step(frame.state, clock);
          done = rules.finished(frame.state, clock);
        }
        if (due > 0) frame.clock += (due * 1000) / hz;
      }
      const before = frame.revision;
      if (command.type === "batch") {
        const end = command.seq + command.inputs.length - 1;
        // Only whole batches can be replayed. Never splice a stale prefix
        // into a different command stream from a second client.
        if (end > frame.seq[index]!) {
          if (command.seq !== frame.seq[index]! + 1) stale();
          for (const input of command.inputs) {
            frame.state = rules.apply(frame.state, input, { ...clock, actor });
            frame.seq[index] = frame.seq[index]! + 1;
            frame.revision++;
            done = rules.finished(frame.state, clock);
            if (done) break;
          }
        }
      } else if (!done && command.type === "input" && command.seq > frame.seq[index]!) {
        if (command.seq !== frame.seq[index]! + 1) stale();
        frame.state = rules.apply(frame.state, command.input, { ...clock, actor });
        frame.seq[index] = command.seq;
        frame.revision++;
        done = rules.finished(frame.state, clock);
      }
      const dirty = frame.revision - frame.savedRevision;
      const age = now - frame.savedAt;
      // A gap, sync, duplicate or new opener ends the burst. There is no
      // idle timer. The next command checks the normal thresholds again.
      const editing = adaptive && frame.revision > before;
      const burst = editing && frame.lastEdit !== undefined && now - frame.lastEdit < 1000;
      if (editing && !done) frame.lastEdit = now;
      else if (frame.lastEdit !== undefined) delete frame.lastEdit;
      const save = !row || recovering || done ||
        dirty >= (burst ? maxEdits : every) ||
        (!finishOnly && age >= (burst ? maxMs : interval) && (rules.step || dirty > 0));
      if (save) {
        frame.savedAt = now;
        frame.savedRevision = frame.revision;
      }
      const checkpoint = encode(frame, 15_360);
      let id = row ? String(row._id) : undefined;
      if (save) {
        const record = { path, room, version, expiresAt, epoch, finished: done, checkpoint };
        if (id) await ctx.db.replace("sessions", id, record);
        else id = await ctx.db.insert("sessions", record);
      }
      if (done) await rules.commit?.(ctx.db, frame.state, clock);
      const dataToCommit = done
        ? null
        : `{"id":${JSON.stringify(id)},"epoch":${epoch},"frame":${checkpoint}}`;
      await bridge.write(dataToCommit, expiresAt);
      return snapshot(done ? "finished" : "active");
    },
  });
}

export interface SessionSnapshot<State> {
  status: "active" | "finished" | "expired";
  version: string;
  epoch: number;
  expiresAt: number;
  state: State;
  tick: number;
  revision: number;
  checkpoint: number;
  lastSeq: number;
  batch?: { actor: string; limit: number; canStart?: boolean };
}

type SessionCommand<Input> =
  | { type: "open" }
  | { type: "sync"; epoch: number }
  | { type: "input"; epoch: number; seq: number; input: Input }
  | { type: "batch"; epoch: number; actor: string; seq: number; inputs: Input[]; start?: boolean };

/** Keep exactly one input in flight. After ambiguous failure, resume to
 * obtain the server's last accepted sequence before choosing what to resend. */
export async function openSession<State, Input>(
  client: Pick<AndromedusClient, "mutation">,
  ref: FunctionReference<
    "mutation",
    "public",
    { room: string; version: string; command: SessionCommand<Input> },
    SessionSnapshot<State>
  >,
  options: { room: string; version: string },
) {
  const { room, version } = options;
  const call = (command: SessionCommand<Input>) => client.mutation(ref, { room, version, command });
  let snapshot = await call({ type: "open" });
  let epoch = snapshot.epoch,
    nextSeq = snapshot.lastSeq + 1;
  let pending = false;
  let uncertain = false;
  async function execute(command: SessionCommand<Input>) {
    if (pending) throw Error("Await the previous session command first.");
    if (command.type !== "open" && uncertain) throw Error("Call resume() to reconcile the previous command.");
    pending = true;
    uncertain = true;
    try {
      snapshot = await call(command);
      epoch = snapshot.epoch;
      nextSeq = snapshot.lastSeq + 1;
      uncertain = false;
      return snapshot;
    } finally {
      pending = false;
    }
  }
  return {
    get snapshot() {
      return snapshot;
    },
    send: (input: Input) => execute({ type: "input", epoch, seq: nextSeq, input }),
    sync: () => execute({ type: "sync", epoch }),
    resume: () => execute({ type: "open" }),
  };
}

/**
 * Predict edits locally, then submit an ordered prefix at a caller-chosen
 * boundary. Only the server runs the authoritative reducer and writes rewards.
 * Call flush at a bounded cadence and before leaving. No background traffic.
 */
export async function openOptimisticSession<State, Input>(
  client: Pick<AndromedusClient, "mutation">,
  ref: FunctionReference<
    "mutation",
    "public",
    { room: string; version: string; command: SessionCommand<Input> },
    SessionSnapshot<State>
  >,
  options: {
    room: string;
    version: string;
    predict(state: State, input: Input): State;
    /** Adjacent, unsent absolute assignments with the same key supersede each other. */
    replaceKey?(input: Input): string | undefined;
  },
) {
  const { version, predict, replaceKey } = options;
  let room = options.room;
  let starting = false;
  const call = (command: SessionCommand<Input>) => client.mutation(ref, { room, version, command });
  let confirmed = await call({ type: "open" });
  if (!confirmed.batch) throw Error("Enable maxBatch on the server before using optimistic sessions.");
  const { actor, limit } = confirmed.batch;
  const copy = <T>(value: T): T => JSON.parse(JSON.stringify(value));
  let predicted = copy(confirmed.state);
  let queue: Input[] = [];
  let queuedBytes = 2; // JSON brackets
  let lastKey: string | undefined;
  let lastSize = 0;
  let beforeLast: State;
  let busy = false;
  let uncertain = false;
  const check = () => {
    if (uncertain) throw Error("Call resume() to reconcile the previous command.");
  };
  function push(input: Input) {
    check();
    if (!starting && confirmed.status !== "active") throw Error("Session ended.");
    const { data: json, bytes } = serialize(input, 2048);
    const key = replaceKey?.(JSON.parse(json));
    const replace = queue.length > 0 && typeof key === "string" && key === lastKey;
    if (!replace && queue.length >= limit) throw Error("Session batch full. Await flush() before pushing more inputs.");
    const size = queuedBytes + bytes + (replace ? -lastSize : Number(queue.length > 0));
    if (size > 8192) throw Error("Session batch too large. Await flush() before pushing more inputs.");
    const base = replace ? beforeLast : predicted;
    predicted = predict(copy(base), JSON.parse(json));
    if (replace) queue.pop();
    queue.push(JSON.parse(json));
    beforeLast = base;
    lastKey = key;
    lastSize = bytes;
    queuedBytes = size;
    return predicted;
  }
  async function submit(mode: "flush" | "sync" | "resume") {
    if (busy) throw Error("Await the previous session command first.");
    if (mode !== "resume") check();
    if (mode === "flush" && !queue.length && !starting) return copy(confirmed);
    if (mode !== "flush" && queue.length) throw Error("Flush pending edits before syncing or resuming.");
    const inputs = queue;
    queue = [];
    queuedBytes = 2;
    busy = true;
    if (mode === "resume") uncertain = true;
    try {
      const result = await call(
        mode === "resume" || (starting && !inputs.length)
          ? { type: "open" }
          : mode === "sync"
            ? { type: "sync", epoch: confirmed.epoch }
            : starting
              ? { type: "batch", epoch: 1, seq: 1, actor, inputs, start: true }
              : { type: "batch", epoch: confirmed.epoch, seq: confirmed.lastSeq + 1, actor, inputs },
      );
      if (result.batch?.actor !== actor || result.batch.limit !== limit) {
        throw Error("Session identity or rules changed. Reopen the session.");
      }
      confirmed = copy(result);
      starting = false;
      if (result.status !== "active" || mode === "resume") {
        queue = [];
        queuedBytes = 2;
      }
      // Rebase edits predicted during the round trip on the actual server state.
      predicted = copy(result.state);
      for (let i = 0; i < queue.length; i++) {
        if (lastKey !== undefined && i === queue.length - 1) beforeLast = copy(predicted);
        predicted = predict(predicted, copy(queue[i]!));
      }
      uncertain = false;
      return result;
    } catch (error) {
      uncertain = true;
      queue = [];
      queuedBytes = 2;
      if (!starting) predicted = copy(confirmed.state);
      throw error;
    } finally {
      busy = false;
    }
  }
  return {
    /** Predict another round on the same authenticated connection. The first
     * flush joins the new room and submits its edits in a single request. */
    nextRound(nextRoom: string, initial: State) {
      check();
      if (busy || starting || queue.length || confirmed.status === "active")
        throw Error("Wait for the current round to end.");
      if (!confirmed.batch?.canStart) throw Error("Redeploy the session rules to enable nextRound().");
      if (nextRoom === room || !/^[a-zA-Z0-9_-]{1,96}$/.test(nextRoom)) throw Error("Choose a fresh room ID.");
      predicted = JSON.parse(encode(initial, 15360));
      room = nextRoom;
      starting = true;
    },
    get starting() {
      return starting;
    },
    get snapshot() {
      if (starting) throw Error("Await the new round's first flush or sync before reading its snapshot.");
      return copy(confirmed);
    },
    get predicted() {
      if (starting) check();
      return predicted;
    },
    get pending() {
      return queue.length;
    },
    push,
    flush: () => submit("flush"),
    sync: () => submit("sync"),
    resume: () => submit("resume"),
  };
}
