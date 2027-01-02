import type { MeterRequest, Operation, UsageAccount } from "./account-usage";

type Report = Extract<Operation, { kind: "report" }>;
export type WakeRead = {
  socket: string; until: number; remaining: number;
  account: UsageAccount; source: string; op: Report;
};
const prefix = "readWindow:";

// Repeated reads of an already settled release can share a budget grant.
// The grant still limits admission. Checkpoint cumulative counters locally
// before returning so a restart cannot lose the closed portion of a window.
export class ReadCheckpoint {
  private acknowledged?: string;
  private lastWindow?: string;
  private skipped = 0;

  constructor(private readonly kv: SyncKvStorage, private readonly stride = 1) {}

  private stamp(account: UsageAccount, source: string, report: Report) {
    const release = report.releases?.[0];
    if (report.releases?.length !== 1 || !release || typeof release === "string") return;
    return `${account.owner}\0${account.mode}\0${account.revision}\0${source}\0${release.day}\0${release.id}`;
  }

  ack(account: UsageAccount, source: string, report: Report) {
    const stamp = this.stamp(account, source, report);
    if (stamp) this.acknowledged = stamp;
  }

  isAcknowledged(account: UsageAccount, source: string, report: Report): boolean {
    if (!this.acknowledged || account.mode === "shadow") return false;
    const stamp = this.stamp(account, source, report);
    return !!stamp && stamp === this.acknowledged;
  }

  save(account: UsageAccount, source: string, report: Report, database?: number) {
    if (!this.acknowledged || !report.window || account.mode === "shadow" ||
        report.settled?.length || report.units.rowsWritten || report.units.fileWrites ||
        database === undefined || report.snapshot?.database !== database ||
        report.snapshot?.files !== undefined || this.stamp(account, source, report) !== this.acknowledged)
      return false;
    // Always persist the first read in a window immediately so recovery can
    // never lose an opened grant; amortize intermediate KV writes across hot
    // read bursts while close/alarm always settles exact cumulative totals.
    if (this.stride > 1 && this.lastWindow === report.window && ++this.skipped < this.stride) {
      return true;
    }
    this.lastWindow = report.window;
    this.skipped = 0;
    // No gauges to regress. Recovery uses the same single-use grant receipt
    // even if the account already received a report but its response was lost.
    const op = { ...report, direct: true, snapshot: undefined };
    this.kv.put(prefix + report.window, { account, source, op });
    return true;
  }

  // The hot writer has its own bounded storage reservation. Reuse the
  // recovery queue, never the read stride or the read resume privilege.
  saveGrowth(account: UsageAccount, source: string, report: Report) {
    if (!report.window || !report.permit || account.mode === "shadow" ||
        report.settled?.length || report.units.fileWrites || report.snapshot?.files !== undefined ||
        report.snapshot?.database === undefined ||
        (report.releases?.length && !this.isAcknowledged(account, source, report))) return false;
    this.kv.put(prefix + report.window, { account, source, op: { ...report, direct: true } });
    return true;
  }

  // Only a settled database gauge can be omitted on crash recovery. Keep
  // the same one-use account receipt as a conventional read checkpoint.
  park(read: WakeRead, database?: number) {
    const { op, account, source } = read;
    if (!op.window || !op.permit || !this.stamp(account, source, op) ||
        account.mode === "shadow" || op.units.rowsWritten || op.units.fileWrites ||
        op.settled?.length || op.snapshot?.files !== undefined ||
        database === undefined || op.snapshot?.database !== database) return false;
    this.kv.put(prefix + op.window, { ...read, op: { ...op, direct: true, snapshot: undefined } });
    return true;
  }

  consume(read: WakeRead) {
    const { account, source, op } = read;
    this.kv.put(prefix + op.window, { account, source, op: { ...op, direct: true, snapshot: undefined } });
  }

  // Called in the same storage transaction as enqueueing the final report.
  discard(window: string) {
    if (this.lastWindow === window) {
      this.lastWindow = undefined;
      this.skipped = 0;
    }
    this.kv.delete(prefix + window);
  }

  // Only at activation, before any new admissions. Never drain a live window.
  recover(resume?: (read: WakeRead) => boolean,
    restoreGrowth?: (account: UsageAccount, source: string, op: Report) => void) {
    for (const [key, item] of this.kv.list<MeterRequest>({ prefix })) {
      if ("socket" in item && resume?.(item as WakeRead)) continue;
      if (restoreGrowth && item.source && item.op.kind === "report" && item.op.snapshot?.database !== undefined)
        restoreGrowth(item.account, item.source, item.op);
      else this.kv.put("usage:" + key, item);
      this.kv.delete(key);
    }
  }
}
