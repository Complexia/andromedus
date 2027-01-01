// Mirrored in both servers. A fast room may carry one extra position
// per socket to the next tick. Collapse backlogs to the newest position.
// Up to five shared, demand-driven timers per hub. No durable state or replay.
import { SLOT_BATCH, SLOT_BIND, SLOT_PAIR, STREAM_FRAME, STREAM_MAX, STREAM_ROOM, streamTopic } from "./stream.js";

const encode = new TextEncoder();
const decode = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
// Never defer the newest sample for an old position after a delayed timer.
const MAX_PREVIOUS_AGE_MS = 20;
export type StreamOutcome = "fanout" | "rate_limited" | "replaced" | "rejected" | "stale" | "discarded";
export interface StreamProbe {
  context(): void;
  admitted(): void;
  checked(gapMs: number): void;
  queued(): void;
  finish(outcome: StreamOutcome, drain?: number, fanout?: number): void;
}
type Position = { data: Uint8Array; at: number; probe?: StreamProbe };
type Update = Position & { slot: number; userId: string; id: Uint8Array; previous?: Position };
type Slots<S extends object> = {
  epoch: number;
  senders: Map<S, { slot: number; id: string }>;
  known: Map<S, number>;
  pairs: Set<S>;
};
type Room<S extends object> = {
  members: Set<S>;
  topic: string;
  header: Uint8Array;
  updates: Map<S, Update>;
  queued: boolean;
  traced?: boolean;
  since: number;
  samples: number;
  fast: boolean;
  recover: boolean;
  deadline?: number;
  lastArrival?: WeakMap<S, number>;
};
function discard(update: Update) {
  update.previous?.probe?.finish("discarded");
  update.probe?.finish("discarded");
}

interface Options<S> {
  now(): number;
  members(sender: S, topic: string): Set<S> | undefined;
  identity(socket: S, topic: string): string | undefined;
  // Return false or zero if backpressure dropped the frame.
  deliver(socket: S, batch: Uint8Array): unknown;
  // A hibernating host must remember the epoch before sending bindings.
  beforeBind?(socket: S, epoch: number): boolean;
  charge(): void;
  schedule?(run: () => void, delayMs: number): void;
}

export class StreamRelay<S extends object> {
  private rates = new WeakMap<S, { at: number; checkedAt: number; tokens: number; excess: number; latestUntil: number; userId?: string; id?: Uint8Array }>();
  private rooms = new WeakMap<Set<S>, Room<S>>();
  private waiting: Record<6 | 10 | 12 | 14 | 16, Room<S>[]> = { 6: [], 10: [], 12: [], 14: [], 16: [] };

  private slots = new WeakMap<Set<S>, Slots<S>>();
  private epoch = 0;

  constructor(private options: Options<S>) {}

  // On wake, seed above all surviving readers before rebuilding any room.
  // Never restore sender identities, slot assignments or delivery masks.
  resumeAfter(epoch: number) {
    this.epoch = Math.max(this.epoch, epoch);
  }

  negotiate(socket: S, topic: string, version?: number, pairs = false): 1 | 2 {
    const members = this.options.members(socket, topic);
    if (!members?.has(socket)) return 1;
    let slots = this.slots.get(members);
    if (version !== 2 || this.epoch >= 0xffffffff) {
      slots?.known.delete(socket);
      slots?.pairs.delete(socket);
      return 1;
    }
    if (!slots) {
      slots = { epoch: ++this.epoch, senders: new Map(), known: new Map(), pairs: new Set() };
      this.slots.set(members, slots);
    }
    slots.known.set(socket, 0);
    if (pairs === true) slots.pairs.add(socket);
    else slots.pairs.delete(socket);
    return 2;
  }

  reset(socket: S, members: Set<S> | undefined, leave: boolean) {
    if (!members) return;
    // A departed sender must not occupy the last pending slot or deliver
    // a pre-disconnect position after an immediate rejoin.
    const updates = this.rooms.get(members)?.updates;
    const pending = updates?.get(socket);
    if (pending) {
      discard(pending);
      updates!.delete(socket);
    }
    const slots = this.slots.get(members);
    if (!slots) return;
    if (leave) { slots.known.delete(socket); slots.pairs.delete(socket); }
    else if (slots.known.has(socket)) slots.known.set(socket, 0);
    if (!slots.known.size) this.slots.delete(members);
    else if (slots.senders.has(socket)) this.rotate(members, slots);
  }

  private rotate(members: Set<S>, slots: Slots<S>) {
    if (this.epoch >= 0xffffffff) {
      this.slots.delete(members);
      return;
    }
    slots.epoch = ++this.epoch;
    slots.senders.clear();
    for (const reader of slots.known.keys()) slots.known.set(reader, 0);
  }

  accept(source: S, bytes: Uint8Array, arrival?: number, probe?: StreamProbe, receivedAt?: number): "invalid" | "forbidden" | "limit_exceeded" | "close" | undefined {
    const now = this.options.now();
    // Use the server's event clock for credit. A configuration or quota
    // wait can release many regularly spaced arrivals in the same tick.
    // A late completion must never rewind the watermark or refill twice.
    const at = receivedAt === undefined ? now : Math.min(receivedAt, now);
    let rate = this.rates.get(source);
    if (!rate) {
      rate = { at, checkedAt: now, tokens: 8000, excess: 0, latestUntil: -Infinity };
      this.rates.set(source, rate);
    } else {
      const gap = now - rate.checkedAt;
      probe?.checked(Math.max(0, gap));
      if (gap >= 150) rate.latestUntil = now + 34;
      if (gap > 0) rate.checkedAt = now;
      // Millitokens avoid losing a whole update to rounding at 30 Hz.
      if (at > rate.at) {
        rate.tokens = Math.min(16000, rate.tokens + (at - rate.at) * 30);
        rate.at = at;
      }
    }
    if (rate.tokens < 1000) {
      probe?.finish("rate_limited");
      return ++rate.excess >= 60 ? "close" : "limit_exceeded";
    }
    rate.tokens -= 1000;
    rate.excess = Math.max(0, rate.excess - 1);
    const start = 2 + bytes[1]!;
    if (bytes[0] !== STREAM_FRAME || bytes.length < 3 || start >= bytes.length ||
        start > 85 || bytes.length - start > STREAM_MAX) return "invalid";
    let topic: string;
    try { topic = decode.decode(bytes.subarray(2, start)); } catch { return "invalid"; }
    if (!streamTopic.test(topic)) return "invalid";
    const userId = this.options.identity(source, topic);
    if (!userId || userId.length > 255) return "forbidden";
    const members = this.options.members(source, topic);
    if (!members?.has(source)) return "forbidden";
    if (members.size > STREAM_ROOM) return "limit_exceeded";
    let room = this.rooms.get(members);
    // Cache only the encoding. Always authorize using the current session.
    if (rate.userId !== userId || !rate.id) {
      const id = encode.encode(userId);
      if (id.length > 255) return "invalid";
      rate.userId = userId;
      rate.id = id;
    }
    if (room && room.updates.size >= STREAM_ROOM && !room.updates.has(source)) return "limit_exceeded";
    this.options.charge();
    if (members.size < 2) { probe?.finish("discarded"); return; }
    if (!room) {
      room = { members, topic, header: encode.encode(topic), updates: new Map(), queued: false, since: now, samples: 0, fast: false, recover: false };
      this.rooms.set(members, room);
    }
    // Account and configuration checks may finish out of order. Never
    // overwrite a newer position, even if its batch has already drained.
    if (arrival !== undefined) {
      const last = room.lastArrival ??= new WeakMap<S, number>();
      if ((last.get(source) ?? -1) >= arrival) { probe?.finish("stale"); return; }
      last.set(source, arrival);
    }
    // Measure accepted cadence without a new timer or per-player history.
    // Keep slower rooms on the latest-only path.
    const elapsed = now - room.since;
    if (elapsed >= 500) {
      room.fast = elapsed < 1000 && room.samples * 1000 > 24 * members.size * elapsed;
      room.recover = elapsed < 1000 && room.samples * 1000 > 16 * members.size * elapsed;
      room.samples = 0;
      room.since = now;
    }
    room.samples++;
    const data = bytes.subarray(start);
    if (probe) {
      probe.queued();
      room.traced = true;
    }
    // Preserve the old cadence for mixed rooms. At 20 Hz recover only
    // when peers can share both positions in a single frame.
    const recover = room.fast || (room.recover && this.slots.get(members)?.pairs.size === members.size);
    const pending = (recover || room.traced) && room.updates.get(source);
    if (recover && pending && pending.userId === userId) {
      pending.previous?.probe?.finish("replaced");
      if (now < rate.latestUntil) {
        pending.previous = undefined;
        pending.probe?.finish("replaced");
      } else {
        pending.previous = { data: pending.data, at: pending.at, probe: pending.probe };
      }
      pending.probe = probe;
      pending.data = data;
      pending.at = now;
    } else {
      if (pending) {
        pending.previous?.probe?.finish("replaced");
        pending.probe?.finish("replaced");
      }
      room.updates.set(source, { slot: 0, userId, id: rate.id, data, at: now, previous: undefined, probe });
    }
    // Busy event loops can dispatch another socket before a due timer.
    // Drain overdue work at ingress and keep the original shared wakeup.
    if (room.updates.size === members.size || (room.deadline !== undefined && now >= room.deadline)) {
      room.deadline = undefined;
      this.flush(room);
    }
    if (!room.queued && room.updates.size) this.arm(room, now);
  }

  private arm(room: Room<S>, now = this.options.now()) {
    // Slightly wider fast-room windows amortize the cost of carrying
    // collisions. A complete batch can still drain before this timer.
    const size = room.members.size;
    const delay = size <= 4 ? 6 : size <= 8 ? (room.fast ? 10 : 12) : room.fast ? 14 : 16;
    const queue = this.waiting[delay];
    room.queued = true;
    room.deadline = now + delay;
    if (queue.push(room) !== 1) return;
    const run = () => {
      this.waiting[delay] = [];
      for (const dirty of queue) {
        dirty.queued = false;
        dirty.deadline = undefined;
        if (dirty.updates.size) this.flush(dirty);
        if (dirty.updates.size) this.arm(dirty);
      }
    };
    if (this.options.schedule) this.options.schedule(run, delay);
    else setTimeout(run, delay);
  }

  private flush(room: Room<S>) {
    const { members, topic, updates } = room;
    const drain = room.traced ? performance.now() : undefined;
    if (room.traced) room.traced = false;
    // Detach samples from the room even when all peers left before the tick.
    if (members.size < 2 || members.size > STREAM_ROOM) {
      if (drain !== undefined) for (const update of updates.values()) discard(update);
      updates.clear();
      return;
    }
    const cutoff = this.options.now() - MAX_PREVIOUS_AGE_MS;
    let carry: Map<S, Update> | undefined;
    let slots = this.slots.get(members);
    let idBytes = 0, mask = 0;
    let size = topic.length + 2;
    for (const [source, update] of updates) {
      // A grant can expire or change between ingress and this tick.
      if (!members.has(source) || this.options.identity(source, topic) !== update.userId) {
        discard(update);
        updates.delete(source);
      } else {
        if (update.previous) {
          if (update.previous.at < cutoff) {
            update.previous.probe?.finish("stale");
            update.previous = undefined;
          } else {
            (carry ??= new Map()).set(source, update);
            if (update.probe) room.traced = true;
          }
        }
        if (slots) {
          let entry = slots.senders.get(source);
          if ((entry && entry.id !== update.userId) || (!entry && slots.senders.size >= STREAM_ROOM)) {
            // An unexpected identity change can happen mid-batch. Send
            // this batch in v1 and start fresh bindings on the next tick.
            this.rotate(members, slots);
            slots = undefined;
          } else {
            if (!entry) {
              entry = { slot: slots.senders.size, id: update.userId };
              slots.senders.set(source, entry);
            }
            update.slot = entry.slot;
            mask |= 1 << entry.slot;
            idBytes += update.id.length;
          }
        }
        size += 3 + update.id.length + (update.previous ?? update).data.length;
      }
    }
    if (!updates.size) return;
    // At most one shared encoding per recipient class. Never mutate the
    // previous position until every format has been serialized.
    const compact = slots && (idBytes > 4 || slots.pairs.size === members.size);
    // No extra timer or write. Use the two-tick fallback on rebind,
    // oversized batches, mixed versions, or missing capability state.
    let pairSize = 0;
    if (compact && carry && slots!.pairs.size === members.size) {
      pairSize = size + 4 - idBytes;
      for (const u of carry.values()) pairSize += 2 + u.data.length;
      if (pairSize > 25000) pairSize = 0;
      else for (const target of members) {
        const known = slots!.known.get(target);
        if (!slots!.pairs.has(target) || known === undefined || (known & mask) !== mask) {
          pairSize = 0;
          break;
        }
      }
    }
    const legacy = !compact || slots!.known.size < members.size;
    let batch: Uint8Array | undefined, bind: Uint8Array | undefined, short: Uint8Array | undefined;
    if (legacy) batch = this.encode(room, size, 0xa2);
    if (pairSize) short = this.encode(room, pairSize, SLOT_PAIR, slots);
    else if (compact) short = this.encode(room, size + 4 - idBytes, SLOT_BATCH, slots);
    const fanout = drain !== undefined ? performance.now() : undefined;
    for (const target of members) {
      if (updates.size === 1 && updates.has(target)) continue;
      if (!this.options.identity(target, topic)) continue;
      const known = compact ? slots!.known.get(target) : undefined;
      try {
        if (known === undefined) {
          this.options.deliver(target, batch ??= this.encode(room, size, 0xa2));
        } else if ((known & mask) === mask) {
          this.options.deliver(target, short!);
        } else {
          if (this.options.beforeBind?.(target, slots!.epoch) === false) {
            // Avoid retrying a full attachment on every tick.
            slots!.known.delete(target);
            slots!.pairs.delete(target);
            this.options.deliver(target, batch ??= this.encode(room, size, 0xa2));
            continue;
          }
          bind ??= this.encode(room, size + 4 + updates.size, SLOT_BIND, slots);
          const result = this.options.deliver(target, bind);
          if (result !== false && result !== 0) slots!.known.set(target, known | mask);
        }
      } catch { /* Dead socket. */ }
    }
    if (carry || drain !== undefined) {
      for (const update of updates.values()) {
        (update.previous ?? update).probe?.finish("fanout", drain, fanout);
        if (pairSize && update.previous) update.probe?.finish("fanout", drain, fanout);
        update.previous = undefined;
      }
    }
    // Recheck membership and identity again on the next drain.
    if (pairSize) room.traced = false;
    if (carry && !pairSize) room.updates = carry;
    else updates.clear();
  }

  private encode(room: Room<S>, size: number, kind: number, slots?: Slots<S>) {
    const { header, updates } = room;
    const batch = new Uint8Array(size);
    batch[0] = kind;
    batch[1] = header.length;
    batch.set(header, 2);
    let at = header.length + 2;
    if (slots) {
      new DataView(batch.buffer).setUint32(at, slots.epoch);
      at += 4;
    }
    for (const update of updates.values()) {
      const { id } = update;
      const paired = kind === SLOT_PAIR && update.previous;
      const { data } = paired ? update : update.previous ?? update;
      if (slots) batch[at++] = paired ? update.slot | 128 : update.slot;
      if (paired) {
        batch[at++] = paired.data.length >> 8;
        batch[at++] = paired.data.length & 255;
        batch.set(paired.data, at);
        at += paired.data.length;
      }
      if (kind !== SLOT_BATCH && kind !== SLOT_PAIR) {
        batch[at++] = id.length;
        batch.set(id, at);
        at += id.length;
      }
      batch[at++] = data.length >> 8;
      batch[at++] = data.length & 255;
      batch.set(data, at);
      at += data.length;
    }
    return batch;
  }
}
