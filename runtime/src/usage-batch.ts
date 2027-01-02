import type { WakeRead } from "./read-checkpoint";
import { GRANT_MS, INTERACTIVE_GRANT_MS, price, type AdmissionResult, type Counters, type Operation, type UsageAccount } from "./account-usage";

type Report = Extract<Operation, { kind: "report" }>;
type Admission = Extract<Operation, { kind: "admit" }>;
// The monetary ceiling usually closes a batch first. Bound the number of
// tiny messages and the number of simultaneous, still unpriced executions.
const maxEvents = 10_000;
const maxInFlight = 256;
const HOT_GAP_MS = 15_000;
// Keep a brief pause between interactive calls inside the same grant.
// This avoids a durable alarm, an outbox write and an acknowledgement
// per burst. Cold calls still settle immediately.
const MIN_IDLE_MS = 1_500;
const MAX_IDLE_MS = 15_000;
// Repeatedly waking an active socket write grant costs a request and a storage
// write per rearm. Keep short bursts quick to settle. After sustained traffic
// allow a longer quiet period, still bounded by the original grant deadline.
const SOCKET_IDLE_MS = 8_000;
type Window = {
  account: UsageAccount; source: string; report: Report; deadline: number; checkpointed?: boolean;
  wake?: WakeRead;
  warmIdle?: number;
  canGrow?: boolean;
  database?: AdmissionResult["database"];
  // A durable read or growth record must retire atomically with the report.
  hasCheckpoint?: boolean;
  next?: Window;
  unused?: boolean;
  last: number; idle: number; remaining: number; count: number; active: number; closed: boolean; growth: number;
};

function merge(target: Counters, units: Counters) {
  for (const name of Object.keys(units) as (keyof Counters)[]) {
    target[name] = (target[name] ?? 0) + units[name]!;
  }
}

// Hot hubs borrow a tiny portion of the account budget. A cold call never
// starts a timer. Unfinished windows are never treated as customer charges.
export class UsageBatch {
  private current?: Window;
  private opening?: Promise<void>;
  private waiters = 0;
  private last = -Infinity;
  private lastGrowthAt = -Infinity;
  private lastAllocation = -Infinity;

  constructor(
    private admit: (account: UsageAccount, source: string, op: Admission) => Promise<AdmissionResult>,
    private send: (account: UsageAccount, source: string, report: Report, coldRead?: boolean, hasCheckpoint?: boolean) => Promise<void>,
    private schedule: (callback: () => Promise<void>, delay: number) => void,
    private now = Date.now,
    private checkpoint?: (account: UsageAccount, source: string, report: Report) => boolean,
    private isReleaseAcknowledged?: (account: UsageAccount, source: string, report: Report) => boolean,
    private wake?: {
      park(read: WakeRead): boolean;
      consume(read: WakeRead): void;
    },
    private defer?: (work: Promise<void>) => void,
    private checkpointGrowth?: (account: UsageAccount, source: string, report: Report) => boolean,
  ) {}

  // One follow-up read may spend the unused portion of the original
  // reservation. The durable alarm settles the first call if nobody returns.
  resume(read: WakeRead): boolean {
    const now = this.now();
    if (this.current || !this.wake || now >= read.until || read.until - now > 45_000) return false;
    const { account, source, op, remaining } = read;
    this.current = { account, source, report: op, remaining, deadline: read.until,
      last: now, idle: read.until - now, active: 0, count: 1, growth: 0,
      closed: false, checkpointed: true, hasCheckpoint: true, wake: read };
    return true;
  }

  async closeSocket(socket: string) {
    const batch = this.current;
    if (batch?.wake?.socket === socket) await this.close(batch);
  }

  // Only one short idle check per open window. Never pin an idle isolate for
  // the full lease. Steady traffic refreshes the deadline without a write.
  private watch(batch: Window, delay = batch.idle) {
    this.schedule(async () => {
      if (batch.closed) return;
      const left = Math.min(batch.deadline, batch.last + batch.idle) - this.now();
      if (left > 0) this.watch(batch, left);
      else await this.close(batch);
    }, delay);
  }

  // A durable wakeup bounds settlement even when a transient idle callback
  // is delayed or cancelled. Closing is idempotent with respect to the timer.
  async flushReads() {
    const batch = this.current;
    if (batch?.checkpointed) await this.close(batch);
  }

  async flushOpen() {
    const batch = this.current;
    if (batch) await this.close(batch);
  }

  /**
   * Returns the next timestamp when the currently open window should close
   * (either its idle timeout or its hard deadline), or `null` if no window is open.
   */
  nextFlushAt(): number | null {
    const batch = this.current;
    if (!batch || batch.closed) return null;
    return Math.min(batch.deadline, batch.last + batch.idle);
  }

  /**
   * Closes the currently open window only if its idle timeout or hard deadline
   * has elapsed. Returns `true` when no open window remains, or `false` if the
   * window is still actively receiving traffic and should remain open.
   */
  async flushIfDue(): Promise<boolean> {
    const batch = this.current;
    if (!batch || batch.closed) return true;
    const dueAt = Math.min(batch.deadline, batch.last + batch.idle);
    if (this.now() < dueAt) return false;
    await this.close(batch);
    return true;
  }

  hasOpen(): boolean {
    return this.current !== undefined && !this.current.closed;
  }

  // Only sustained message traffic approaches the event ceiling before the
  // monetary ceiling. Ask once, with no units: exact admission must never
  // prepay a future event. A denied or late grant cannot authorize work.
  private async replenish(batch: Window) {
    const { account, source } = batch;
    const window = crypto.randomUUID();
    const started = this.now();
    let result: AdmissionResult;
    try {
      result = await this.admit(account, source, { kind: "admit", window });
    } catch {
      return; // Normal blocking admission still runs at the boundary.
    }
    if (!result.grant) return;
    const report: Report = { kind: "report", window, permit: result.permit, units: {} };
    if (this.current !== batch || batch.closed || this.now() >= batch.deadline) {
      await this.send(account, source, report);
      return;
    }
    batch.next = {
      account, source, report, remaining: result.grant, deadline: started + GRANT_MS,
      last: started, idle: batch.idle, active: 0, count: 0, growth: 0, closed: false, unused: true,
    };
  }

  private async close(batch: Window, coldRead = false, rollover = false) {
    const next = batch.next;
    batch.next = undefined;
    if (this.current === batch) this.current = undefined;
    batch.closed = true;
    if (next && rollover && next.deadline > this.now()) {
      next.last = this.now();
      this.watch(this.current = next);
    }
    const release = next && this.current !== next;
    try {
      if (!batch.active && (batch.count || batch.unused)) {
        batch.count = 0;
        batch.unused = false;
        // Checkpointed reads observed an already-acknowledged size. A later
        // deletion can bypass admission. Never restore the old gauge on idle.
        const report = batch.checkpointed ? { ...batch.report, snapshot: undefined } : batch.report;
        await this.send(batch.account, batch.source, report, coldRead, batch.hasCheckpoint);
      }
    } finally {
      // An unused hold must never delay recording actual work.
      if (release) await this.close(next);
    }
  }

  async begin(account: UsageAccount, source: string, units: Counters, growth: number, socket?: string, upgrade = false): Promise<Window> {
    const base = price(units);
    const nowMs = this.now();
    const gap = nowMs - this.last;
    const hot = gap <= HOT_GAP_MS;
    this.last = nowMs;
    if (growth) this.lastGrowthAt = nowMs;
    for (;;) {
      if (this.opening) {
        this.waiters++;
        try {
          await this.opening;
        } finally {
          this.waiters--;
        }
        continue;
      }
      const batch = this.current;
      if (batch) {
        if ((batch.wake && batch.wake.socket !== socket) || batch.source !== source || batch.account.owner !== account.owner ||
            batch.account.mode !== account.mode || batch.account.revision !== account.revision ||
            batch.deadline <= this.now() || batch.remaining < base || batch.count >= maxEvents ||
            batch.active >= maxInFlight || (growth && !batch.growth && (!batch.canGrow || batch.hasCheckpoint))) {
          await this.close(batch, false, batch.count >= maxEvents && !growth &&
            batch.source === source && batch.account.owner === account.owner &&
            batch.account.mode === account.mode && batch.account.revision === account.revision);
          continue;
        }
        if (batch.wake) {
          // Retire the resume right before any await or application work.
          this.wake!.consume(batch.wake);
          // An immediate second read of an acknowledged release is still
          // inside its normal in-memory batching window. A recovered or
          // idle grant must always settle after this single follow-up.
          if (batch.warmIdle && this.now() < batch.last + batch.warmIdle) {
            batch.idle = batch.warmIdle;
            batch.warmIdle = undefined;
          } else {
            this.current = undefined;
            batch.closed = true;
          }
          batch.wake = undefined;
        }
        // The account checked storage at grant time. A parked read is never
        // promotable: its on-disk receipt is strictly read-only.
        if (growth && !batch.growth) batch.growth = growth;
        batch.idle = Math.min(MAX_IDLE_MS, Math.max(batch.idle, gap * 1.5));
        batch.last = this.now();
        batch.count++;
        batch.active++;
        batch.remaining -= base;
        merge(batch.report.units, units);
        // A reconnect after a long gap can inherit the HTTP idle window.
        // Settle before hibernation even if the socket stops sending.
        if (batch.growth && batch.report.units.messages)
          batch.idle = batch.report.units.messages >= 8 ? SOCKET_IDLE_MS : Math.min(batch.idle, SOCKET_IDLE_MS);
        if (batch.count === maxEvents - 500 && this.defer && !batch.growth &&
            batch.report.window && account.mode !== "shadow" &&
            (batch.report.units.messages ?? 0) >= 9_000 && batch.deadline - batch.last > 1_000) {
          this.defer(this.replenish(batch));
        }
        return batch;
      }
      const preview = account.mode === "shadow";
      const window = hot || !growth ? crypto.randomUUID() : undefined;
      // When writes occurred recently (e.g. mixed read/write load), open the
      // grant with growth enabled so reads and writes share one window instead
      // of closing and re-admitting on every write.
      const windowGrowth = growth || (hot && nowMs - this.lastGrowthAt <= HOT_GAP_MS ? 1 : 0);
      const started = this.now();
      let opened: Window | undefined;
      const open = async () => {
        const { grant = 0, permit, canGrow, extended, database }: AdmissionResult = preview
          ? { grant: window ? 1_000_000 : 0, permit: undefined }
          : await this.admit(account, source, { kind: "admit", units, growth: windowGrowth, window,
              ...(upgrade || (growth && units.messages) ? { interactive: true } : {}),
              ...(windowGrowth && window && this.checkpointGrowth && nowMs - this.lastAllocation < HOT_GAP_MS
                ? { bufferGrowth: true } : {}) });
        // Exact admission already collected the base cost. The trailing report
        // carries only measured execution, tied to this admission's permit.
        // Promote a cold window to open when concurrent waiters queued behind
        // this admission so bursts coalesce into one RPC instead of two.
        const keepOpen = (hot || this.waiters > 0 || (!!socket && !!this.wake && !windowGrowth)) && !!grant;
        opened = {
          account, source, remaining: grant - base, deadline: started + (extended ? INTERACTIVE_GRANT_MS : GRANT_MS),
          last: started, idle: keepOpen ? Math.min(MAX_IDLE_MS, Math.max(MIN_IDLE_MS, hot ? gap * 1.5 : 0)) : 0,
          active: 1, count: 1, closed: !keepOpen, growth: windowGrowth, canGrow: upgrade && canGrow, database,
          report: { kind: "report", window: grant ? window : undefined, permit,
            units: grant || preview ? { ...units } : {} },
        };
        if (windowGrowth && units.messages) opened.idle = Math.min(opened.idle, SOCKET_IDLE_MS);
        if (!opened.closed) this.watch(this.current = opened);
      };
      this.opening = open().finally(() => { this.opening = undefined; });
      await this.opening;
      return opened!;
    }
  }

  private park(batch: Window, socket: string) {
    const until = Math.min(batch.deadline, batch.last + 45_000);
    if (!this.wake || this.current !== batch || batch.active || batch.growth || batch.wake ||
        batch.remaining <= 0 || batch.count >= maxEvents || until <= this.now()) return false;
    const read = { account: batch.account, source: batch.source, op: batch.report,
      socket, until, remaining: batch.remaining };
    if (!this.wake.park(read)) return false;
    if (this.isReleaseAcknowledged?.(batch.account, batch.source, batch.report)) batch.warmIdle = batch.idle;
    batch.hasCheckpoint = true;
    batch.wake = read;
    batch.checkpointed = true;
    batch.deadline = until;
    batch.idle = until - batch.last;
    return true;
  }

  async finish(batch: Window, delta: Report, query = false, socket?: string) {
    const { report } = batch;
    merge(report.units, delta.units);
    const before = report.snapshot?.database ?? batch.database?.base;
    const after = delta.snapshot?.database;
    const changed = before !== undefined && before !== after;
    if (changed && after !== undefined && after > before && batch.growth) this.lastAllocation = this.now();
    report.snapshot = { ...report.snapshot, ...delta.snapshot };
    for (const release of delta.releases ?? []) {
      const releases = report.releases ??= [];
      if (!releases.some(r => r === release || (typeof r === "object" && typeof release === "object" &&
          r.id === release.id && r.day === release.day))) releases.push(release);
    }
    if (delta.settled?.length) (report.settled ??= []).push(...delta.settled);
    batch.remaining -= price(delta.units);
    batch.active--;
    batch.checkpointed = false;
    // The first query can share a reservation with its upgrade request.
    // A cold socket can also send its first query long after connecting.
    if (socket && !changed && report.units.messages === 1 &&
        (batch.count === 1 || (batch.count === 2 && report.units.requests === 1)) &&
        this.park(batch, socket)) return;
    const closing = batch.closed || batch.count >= maxEvents || batch.remaining <= 0 ||
      !!delta.settled?.length || delta.snapshot?.files !== undefined || batch.deadline <= this.now();
    // The ledger supplied this hub's acknowledged base and reserved the
    // entire range. Only fold monotonically growing pages during a burst.
    // Persist each new gauge with its counters before returning to the app.
    // Several responses can observe one shared commit. Snapshot on the
    // first increase even while its siblings are active. The reservation
    // stays held until the last completion, and admissions and measured
    // work are already cumulative. Never project unobserved execution.
    if (changed && !closing && batch.database && after !== undefined && after > before &&
        after <= batch.database.ceiling && this.checkpointGrowth) {
      try {
        if (this.checkpointGrowth(batch.account, batch.source, report)) {
          batch.hasCheckpoint = true;
          batch.deadline = Math.min(batch.deadline, this.now() + 5000);
          return;
        }
      } catch { /* Fall back to the normal, immediate durable report. */ }
    }
    if (closing || changed) {
      // Only a single, cold read may return once the outbox is durable.
      await this.close(batch, query && batch.closed && batch.count === 1 && !batch.growth,
        batch.count >= maxEvents && !changed && !delta.settled?.length && delta.snapshot?.files === undefined);
    } else if (report.releases?.length) {
      batch.checkpointed = !batch.growth && !!this.checkpoint?.(batch.account, batch.source, report);
      if (batch.checkpointed) batch.hasCheckpoint = true;
      if (!batch.checkpointed && !(batch.growth && this.isReleaseAcknowledged?.(batch.account, batch.source, report))) {
        await this.close(batch);
      }
    }
  }
}
