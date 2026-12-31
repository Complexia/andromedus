import { streamUpdate } from "./stream.js";
import type { WebSocketLike } from "./types.js";

type StreamSocket = Pick<WebSocketLike, "send" | "bufferedAmount">;

// Keep fractional deadlines (especially 1000/30) instead of accumulating
// timer rounding on every tick. Recover up to 4 ms of jitter. After a stall
// start fresh rather than attempting to send a burst of missed samples.
export function nextStreamDeadline(due: number, now: number, interval: number) {
  if (!due || now >= due + interval) return now + interval;
  return Math.max(due, now - 4) + interval;
}

const clock = () => globalThis.performance?.now() ?? Date.now();

export function streamSender(
  header: Uint8Array,
  hz: number,
  ready: () => StreamSocket | null,
  credential: () => string | null,
) {
  const interval = 1000 / hz;
  // The transport cannot retract a write. Keep one replaceable position
  // while it drains, with a bounded retry window after the last due tick.
  const pollMs = 33, expiryMs = 250;
  const recoveryMs = Math.min(54, Math.ceil(interval) + 4);
  let due = 0, scheduled = 0, retrying = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let pending: Uint8Array | undefined;
  let pendingSocket: StreamSocket | null = null;
  let pendingToken: string | null = null;

  function clear() {
    if (timer !== undefined) clearTimeout(timer);
    timer = pending = undefined;
    pendingSocket = pendingToken = null;
    scheduled = 0;
    retrying = false;
  }

  function transmit(socket: StreamSocket, frame: Uint8Array, now: number) {
    due = nextStreamDeadline(due, now, interval);
    try { socket.send(frame); } catch { /* Best effort. */ }
  }

  function flush() {
    timer = undefined;
    const socket = pendingSocket, token = pendingToken, frame = pending;
    const now = clock();
    if (!socket || !frame || ready() !== socket || credential() !== token ||
        now - scheduled > expiryMs) return clear();
    if (socket.bufferedAmount) {
      retrying = true;
      timer = setTimeout(flush, pollMs);
      return;
    }
    // A retry just before the next update can leave a paced producer
    // permanently one tick behind. Give it one chance to replace the
    // sample, then flush even if the producer has stopped.
    if (retrying && now - scheduled < recoveryMs) {
      retrying = false;
      timer = setTimeout(flush, Math.ceil(scheduled + recoveryMs - now));
      return;
    }
    clear();
    transmit(socket, frame, now);
  }

  function send(data: Uint8Array) {
    const socket = ready();
    if (!socket) {
      clear();
      return false;
    }
    // Own a single complete frame until dispatch. The caller may reuse its
    // buffer immediately, and the transport may retain ours after send().
    if (pending && data instanceof Uint8Array && pending.length === header.length + data.length) {
      pending.set(data, header.length);
    } else {
      pending = streamUpdate(header, data);
    }
    pendingSocket = socket;
    pendingToken = credential();
    const now = clock();
    scheduled = Math.max(now, due);
    if (now >= due && socket.bufferedAmount) {
      if (timer === undefined) {
        retrying = true;
        timer = setTimeout(flush, pollMs);
      }
    } else if (now >= due) {
      const frame = pending;
      clear();
      transmit(socket, frame, now);
    } else if (timer === undefined) {
      timer = setTimeout(flush, Math.ceil(due - now));
    }
    return true;
  }

  return { send, clear };
}
