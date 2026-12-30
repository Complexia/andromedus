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

export function readStreamBatch(bytes: Uint8Array) {
  if (bytes[0] !== BATCH || bytes.length > 25000) return;
  let at = 2 + bytes[1]!;
  const samples: StreamSample[] = [];
  try {
    const topic = decoder.decode(bytes.subarray(2, at));
    if (!streamTopic.test(topic)) return;
    while (at < bytes.length) {
      const length = bytes[at++]!;
      if (!length || at + length + 2 > bytes.length || samples.length >= STREAM_ROOM) return;
      const userId = decoder.decode(bytes.subarray(at, at + length));
      at += length;
      const size = bytes[at++]! * 256 + bytes[at++]!;
      if (!size || size > STREAM_MAX || at + size > bytes.length) return;
      samples.push({ userId, data: bytes.subarray(at, at + size) });
      at += size;
    }
    if (samples.length) return { topic, samples };
  } catch { return; }
}
