// Mirrored in both servers. One latest sample per socket per room.
// Up to four shared, demand-driven timers per hub. No durable state or replay.
import { STREAM_FRAME, STREAM_MAX, STREAM_ROOM, streamTopic } from "./stream.js";

const encode = new TextEncoder();
const decode = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
type Update = { userId: string; data: Uint8Array; id: Uint8Array };
type Room<S extends object> = {
  members: Set<S>;
  topic: string;
  header: Uint8Array;
  updates: Map<S, Update>;
  queued: boolean;
  since: number;
  samples: number;
  fast: boolean;
  lastArrival?: WeakMap<S, number>;
};
interface Options<S> {
  now(): number;
  members(sender: S, topic: string): Set<S> | undefined;
  identity(socket: S, topic: string): string | undefined;
  deliver(socket: S, batch: Uint8Array): void;
  charge(): void;
  schedule?(run: () => void, delayMs: number): void;
}

export class StreamRelay<S extends object> {
  private rates = new WeakMap<S, { at: number; tokens: number; excess: number; userId?: string; id?: Uint8Array }>();
  private rooms = new WeakMap<Set<S>, Room<S>>();
  private waiting: Record<6 | 8 | 12 | 16, Room<S>[]> = { 6: [], 8: [], 12: [], 16: [] };

  constructor(private options: Options<S>) {}

  accept(source: S, bytes: Uint8Array, arrival?: number): "invalid" | "forbidden" | "limit_exceeded" | "close" | undefined {
    const now = this.options.now();
    let rate = this.rates.get(source);
    if (!rate) {
      rate = { at: now, tokens: 8, excess: 0 };
      this.rates.set(source, rate);
    }
    // Keep the initial eight tokens. Bank up to half a second of jitter
    // credit on an established connection, shared across all its rooms.
    if (now > rate.at) {
      rate.tokens = Math.min(16, rate.tokens + (now - rate.at) * 0.03);
      rate.at = now;
    }
    if (rate.tokens < 1) return ++rate.excess >= 60 ? "close" : "limit_exceeded";
    rate.tokens--;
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
    if (members.size < 2) return;
    if (!room) {
      room = { members, topic, header: encode.encode(topic), updates: new Map(), queued: false, since: now, samples: 0, fast: false };
      this.rooms.set(members, room);
    }
    // Account and configuration checks may finish out of order. Never
    // overwrite a newer position, even if its batch has already drained.
    if (arrival !== undefined) {
      const last = room.lastArrival ??= new WeakMap<S, number>();
      if ((last.get(source) ?? -1) >= arrival) return;
      last.set(source, arrival);
    }
    // Measure accepted cadence without a new timer or per-player history.
    // Smaller batches help fast rooms avoid overwriting jittered samples.
    const elapsed = now - room.since;
    if (elapsed >= 500) {
      room.fast = elapsed < 1000 && room.samples * 1000 > 24 * members.size * elapsed;
      room.samples = 0;
      room.since = now;
    }
    room.samples++;
    room.updates.set(source, { userId, id: rate.id, data: bytes.subarray(start) });
    // Waiting cannot improve a complete batch. Leave the existing timer
    // armed so another round in this window never needs a second timer.
    if (room.updates.size === members.size) {
      this.flush(room);
    } else if (!room.queued) {
      // Wider windows amortize fanout for crowded rooms. Keep a room on
      // its original timer until it drains, even if membership changes.
      const delay = members.size <= 4 ? 6
        : members.size <= 8 ? (room.fast ? 8 : 12)
        : room.fast ? 12 : 16;
      const queue = this.waiting[delay];
      room.queued = true;
      if (queue.push(room) === 1) {
        const run = () => {
          this.waiting[delay] = [];
          for (const dirty of queue) {
            dirty.queued = false;
            if (dirty.updates.size) this.flush(dirty);
          }
        };
        if (this.options.schedule) this.options.schedule(run, delay);
        else setTimeout(run, delay);
      }
    }
  }

  private flush({ members, topic, header, updates }: Room<S>) {
    // Detach samples from the room even when all peers left before the tick.
    if (members.size < 2 || members.size > STREAM_ROOM) {
      updates.clear();
      return;
    }
    let size = topic.length + 2;
    for (const [source, update] of updates) {
      // A grant can expire or change between ingress and this tick.
      if (!members.has(source) || this.options.identity(source, topic) !== update.userId) updates.delete(source);
      else size += 3 + update.id.length + update.data.length;
    }
    if (!updates.size) return;
    const batch = new Uint8Array(size);
    batch[0] = 0xa2;
    batch[1] = topic.length;
    batch.set(header, 2);
    let at = topic.length + 2;
    for (const { id, data } of updates.values()) {
      batch[at++] = id.length;
      batch.set(id, at);
      at += id.length;
      batch[at++] = data.length >> 8;
      batch[at++] = data.length & 255;
      batch.set(data, at);
      at += data.length;
    }
    for (const target of members) {
      if (updates.size === 1 && updates.has(target)) continue;
      if (!this.options.identity(target, topic)) continue;
      try { this.options.deliver(target, batch); } catch { /* Dead socket. */ }
    }
    updates.clear();
  }
}
