// Mirrored in the SDK and runtime so either package can be installed alone.
// Only contended calls allocate a waiter. Never persist inputs or poll for slots.
const WAIT_MS = 2000;
const MAX_WAITING = 8;
const MAX_BYTES = 2 * 1024 * 1024;

export class ComputeQueue {
  private waiting = new Set<(reason?: "closed" | "timeout") => boolean>();
  private bytes = 0;

  constructor(private busy: () => Error, private interrupted: () => Error) {}

  checkCapacity(size: number) {
    if (this.waiting.size >= MAX_WAITING || this.bytes + size > MAX_BYTES) throw this.busy();
  }

  wait(size: number, signal?: AbortSignal, claim?: () => void): Promise<void> {
    if (signal?.aborted) throw this.interrupted();
    this.checkCapacity(size);
    const deadline = Date.now() + WAIT_MS;
    return new Promise<void>((resolve, reject) => {
      const cancel = () => finish("closed");
      const finish = (reason?: "closed" | "timeout") => {
        if (!this.waiting.delete(finish)) return false;
        this.bytes -= size;
        clearTimeout(timer);
        signal?.removeEventListener("abort", cancel);
        // A release can race a delayed timer on a busy event loop.
        if (reason === "closed" || signal?.aborted) reject(this.interrupted());
        else if (reason === "timeout" || Date.now() >= deadline) reject(this.busy());
        else {
          claim?.();
          resolve();
          return true;
        }
        return false;
      };
      const timer = setTimeout(() => finish("timeout"), WAIT_MS);
      this.bytes += size;
      this.waiting.add(finish);
      signal?.addEventListener("abort", cancel, { once: true });
    });
  }

  // Transfer ownership synchronously so a new arrival cannot steal the slot.
  grant() {
    if (!this.waiting.size) return false;
    for (const finish of this.waiting) if (finish()) return true;
    return false;
  }

  close() {
    for (const finish of this.waiting) finish("closed");
  }
}
