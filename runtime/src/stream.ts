// Mirrored in the standalone SDK and runtime. Frames have a one-byte
// discriminator and a length-prefixed ASCII topic. Only the relay assigns IDs.
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
export const STREAM_MAX = 512;
export const STREAM_ROOM = 32;
export const STREAM_PREFIX = "auth:stream:";
export const STREAM_FRAME = 0xa1;
const BATCH = 0xa2;
export const streamTopic = /^auth:stream:(?:locked:)?[A-Za-z0-9_-]{1,64}$/;
// Optional continuity hint. Only match within the same authorized user and room.
export function validStreamKey(value: unknown): string | undefined {
  return typeof value === "string" && /^[a-f0-9]{32}$/.test(value) ? value : undefined;
}

export function streamAllowed(topic: string, claims?: Record<string, unknown>) {
  if (!topic.startsWith("auth:stream:locked:")) return true;
  return Array.isArray(claims?.topics) && claims.topics.includes(topic);
}

export function streamHeader(topic: string) {
  if (!streamTopic.test(topic)) throw new Error("Use a room name of 1–64 letters, digits, underscores or dashes.");
  const header = new Uint8Array(2 + topic.length);
  header[0] = STREAM_FRAME;
  header[1] = topic.length;
  header.set(encoder.encode(topic), 2);
  return header;
}

export function streamUpdate(header: Uint8Array, data: Uint8Array) {
  if (!(data instanceof Uint8Array) || !data.length || data.length > STREAM_MAX)
    throw new RangeError("Stream updates must be 1–512 bytes.");
  const bytes = new Uint8Array(header.length + data.length);
  bytes.set(header);
  bytes.set(data, header.length);
  return bytes;
}

export type StreamSample = { userId: string; data: Uint8Array };

export const SLOT_BATCH = 0xa3;
export const SLOT_BIND = 0xa4;
export const SLOT_PAIR = 0xa5;
export type StreamDictionary = { epoch: number; ids: string[] };

// Bindings travel with the first batch that needs them, on the same ordered
// socket. Validate the entire batch before installing any new identities.
export function readStreamBatch(bytes: Uint8Array, lookup?: (topic: string) => StreamDictionary | undefined) {
  const kind = bytes[0];
  const compact = kind === SLOT_BATCH || kind === SLOT_PAIR;
  if ((kind !== BATCH && !compact && kind !== SLOT_BIND) || bytes.length > 25000) return;
  let at = 2 + bytes[1]!;
  const samples: StreamSample[] = [];
  let previous: StreamSample[] | undefined;
  try {
    const topic = decoder.decode(bytes.subarray(2, at));
    if (!streamTopic.test(topic)) return;
    let dict: StreamDictionary | undefined, epoch = 0, ids: string[] | undefined, seen = 0;
    if (kind !== BATCH) {
      dict = lookup?.(topic);
      if (!dict) return;
      epoch = new DataView(bytes.buffer, bytes.byteOffset + at, 4).getUint32(0);
      at += 4;
      if (!epoch || epoch < dict.epoch || (compact && epoch !== dict.epoch)) return;
      ids = compact ? dict.ids : epoch === dict.epoch ? dict.ids.slice() : [];
    }
    while (at < bytes.length) {
      if (samples.length >= STREAM_ROOM) return;
      let slot = -1, paired = false;
      if (ids) {
        slot = bytes[at++]!;
        if (kind === SLOT_PAIR && slot >= 128) {
          paired = true;
          slot -= 128;
        }
        if (slot >= STREAM_ROOM || (seen & (1 << slot))) return;
        seen |= 1 << slot;
      }
      let userId: string | undefined;
      if (compact) {
        userId = ids![slot];
        if (!userId) return;
      } else {
        const length = bytes[at++]!;
        if (!length || at + length + 2 > bytes.length) return;
        userId = decoder.decode(bytes.subarray(at, at + length));
        at += length;
        if (ids) {
          if (ids[slot] && ids[slot] !== userId) return;
          ids[slot] = userId;
        }
      }
      if (paired) {
        const length = bytes[at++]! * 256 + bytes[at++]!;
        if (!length || length > STREAM_MAX || at + length > bytes.length) return;
        (previous ??= []).push({ userId, data: bytes.subarray(at, at + length) });
        at += length;
      }
      const size = bytes[at++]! * 256 + bytes[at++]!;
      if (!size || size > STREAM_MAX || at + size > bytes.length) return;
      samples.push({ userId, data: bytes.subarray(at, at + size) });
      at += size;
    }
    if (!samples.length || (kind === SLOT_PAIR && !previous)) return;
    if (dict && kind === SLOT_BIND) {
      dict.epoch = epoch;
      dict.ids = ids!;
    }
    return { topic, samples, previous };
  } catch { return; }
}
