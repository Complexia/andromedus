// Mirrored in both servers. No durable state or replay. One timer per
// active hub, one latest sample per socket per room, one encoding per batch.
import { STREAM_FRAME, STREAM_MAX, STREAM_ROOM, streamTopic } from "./stream.js";

const encode = new TextEncoder();
const decode = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
type Update<S> = { source: S; userId: string; data: Uint8Array; id: Uint8Array };
interface Options<S> {
  now(): number;
  members(sender: S, topic: string): Set<S> | undefined;
  identity(socket: S, topic: string): string | undefined;
  deliver(socket: S, batch: Uint8Array): void;
  charge(): void;
  schedule?(run: () => void): void;
}

export class StreamRelay<S extends object> {
  private rates = new WeakMap<S, { at: number; tokens: number; excess: number }>();
  private pending = new Map<Set<S>, { topic: string; updates: Map<S, Update<S>> }>();

  constructor(private options: Options<S>) {}

  accept(source: S, bytes: Uint8Array): "invalid" | "forbidden" | "limit_exceeded" | "close" | undefined {
    const now = this.options.now();
    let rate = this.rates.get(source);
    if (!rate) {
      rate = { at: now, tokens: 8, excess: 0 };
      this.rates.set(source, rate);
    }
    rate.tokens = Math.min(8, rate.tokens + Math.max(0, now - rate.at) * 0.03);
    rate.at = now;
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
    const room = this.pending.get(members);
    const old = room?.updates.get(source);
    const id = old?.userId === userId ? old.id : encode.encode(userId);
    if (id.length > 255) return "invalid";
    if (room && !old && room.updates.size >= STREAM_ROOM) return "limit_exceeded";
    this.options.charge();
    if (members.size < 2) return;
    const update = { source, userId, id, data: bytes.subarray(start) };
    if (room) {
      room.updates.set(source, update);
      return;
    }
    this.pending.set(members, { topic, updates: new Map([[source, update]]) });
    if (this.pending.size === 1) {
      const run = () => this.flush();
      if (this.options.schedule) this.options.schedule(run);
      else setTimeout(run, 33);
    }
  }

  private flush() {
    for (const [members, { topic, updates }] of this.pending) {
      if (members.size < 2 || members.size > STREAM_ROOM) continue;
      let size = topic.length + 2;
      for (const [source, update] of updates) {
        // A grant can expire or change between ingress and this tick.
        if (!members.has(source) || this.options.identity(source, topic) !== update.userId) updates.delete(source);
        else size += 3 + update.id.length + update.data.length;
      }
      if (!updates.size) continue;
      const batch = new Uint8Array(size);
      batch[0] = 0xa2;
      batch[1] = topic.length;
      batch.set(encode.encode(topic), 2);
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
    }
    this.pending.clear();
  }
}
