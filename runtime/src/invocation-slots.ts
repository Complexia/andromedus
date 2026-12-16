import { LiveError } from "./types";

// Per-hub backpressure after authentication and quota admission. The waiting
// room is only for bounded, network-disabled reads and mutations. Actions and
// nested external work must never have to wait for a slot held by their caller.
export class InvocationSlots {
  private active = 0;
  private waitingBytes = 0;
  private waiting = new Set<() => void>();

  acquire(bytes: number, queueable: boolean): Promise<void> | undefined {
    if (this.active < 16) {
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
      this.waiting.add(grant);
    });
  }

  release() {
    const next = this.waiting.values().next().value;
    if (next) next();
    else this.active--;
  }
}
