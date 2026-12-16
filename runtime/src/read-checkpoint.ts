import type { MeterRequest, Operation, UsageAccount } from "./account-usage";

type Report = Extract<Operation, { kind: "report" }>;
const prefix = "readWindow:";

// Repeated reads of an already settled release can share a budget grant.
// The grant still limits admission. Checkpoint cumulative counters locally
// before returning so a restart cannot lose the closed portion of a window.
export class ReadCheckpoint {
  private acknowledged?: string;

  constructor(private readonly kv: SyncKvStorage) {}

  private stamp(account: UsageAccount, source: string, report: Report) {
    const release = report.releases?.[0];
    if (report.releases?.length !== 1 || !release || typeof release === "string") return;
    return JSON.stringify([account.owner, account.mode, account.revision, source, release.day, release.id]);
  }

  ack(account: UsageAccount, source: string, report: Report) {
    const stamp = this.stamp(account, source, report);
    if (stamp) this.acknowledged = stamp;
  }

  save(account: UsageAccount, source: string, report: Report, database?: number) {
    if (!this.acknowledged || !report.window || account.mode === "shadow" ||
        report.settled?.length || report.units.rowsWritten || report.units.fileWrites ||
        database === undefined || report.snapshot?.database !== database ||
        report.snapshot?.files !== undefined || this.stamp(account, source, report) !== this.acknowledged)
      return false;
    // No gauges to regress. Recovery uses the same single-use grant receipt
    // even if the account already received a report but its response was lost.
    const op = { ...report, direct: true, snapshot: undefined };
    this.kv.put(prefix + report.window, { account, source, op });
    return true;
  }

  // Called in the same storage transaction as enqueueing the final report.
  discard(window: string) {
    this.kv.delete(prefix + window);
  }

  // Only at activation, before any new admissions. Never drain a live window.
  recover() {
    for (const [key, item] of this.kv.list<MeterRequest>({ prefix })) {
      this.kv.put("usage:" + key, item);
      this.kv.delete(key);
    }
  }
}
