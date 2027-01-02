import { LiveError } from "./types";

// Per-hub backpressure after authentication and quota admission. The waiting
// room is only for bounded, network-disabled reads and mutations. Actions and
// nested external work must never have to wait for a slot held by their caller.
export class InvocationSlots {
  private active = 0;
  private waitingBytes = 0;
  private waiting = new Map<() => void, string | undefined>();
  private occupied = new Set<string>();

  acquire(bytes: number, queueable: boolean, room?: string): Promise<void> | undefined {
    if (this.active < 16 && (!room || !this.occupied.has(room))) {
      if (room) this.occupied.add(room);
      this.active++;
      return;
    }
    const busy = () => new LiveError("limit_exceeded", "Too many active function calls.");
    if (!queueable || this.waiting.size >= 112 || this.waitingBytes + bytes > 4 * 1024 * 1024) throw busy();
    this.waitingBytes += bytes;
    return new Promise<void>((resolve, reject) => {
      const grant = () => {
        clearTimeout(timer);
        this.waiting.delete(grant);
        this.waitingBytes -= bytes;
        resolve();
      };
      const timer = setTimeout(() => {
        if (this.waiting.delete(grant)) {
          this.waitingBytes -= bytes;
          reject(busy());
        }
      }, 1000);
      this.waiting.set(grant, room);
    });
  }

  release(room?: string) {
    if (room) this.occupied.delete(room);
    // Pass the active slot to the first runnable invocation. A hot room
    // cannot consume all 16 slots with callers waiting on each other.
    for (const [grant, key] of this.waiting) {
      if (key && this.occupied.has(key)) continue;
      if (key) this.occupied.add(key);
      grant();
      return;
    }
    this.active--;
  }
}
