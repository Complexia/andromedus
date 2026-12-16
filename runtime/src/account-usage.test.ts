import { ReadCheckpoint } from "./read-checkpoint";
import { UsageBatch } from "./usage-batch";
import { expect, test } from "bun:test";
import { LiveUsage, meter, allocateSlice, accountOperation, type UsageAccount, type Operation, type AdmissionResult } from "./account-usage";

const start = Date.UTC(2026, 3, 1);
const day = 24 * 60 * 60 * 1000;
function ledger(tier: UsageAccount["tier"] = "free", mode: UsageAccount["mode"] = "enforce") {
  const records = new Map<string, unknown>();
  const jobs: { id: string; threshold: number }[] = [];
  let writes = 0;
  const account: UsageAccount = { owner: "owner", tier, revision: 1, mode };
  const kv: SyncKvStorage = {
    get: <T>(key: string) => structuredClone(records.get(key)) as T | undefined,
    put: (key, value) => { writes++; records.set(key, structuredClone(value)); },
    delete: key => records.delete(key),
    list: <T>(opts?: SyncKvListOptions) => [...records]
      .filter(([key]) => key.startsWith(opts?.prefix ?? "") && (!opts?.startAfter || key > opts.startAfter))
      .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
      .slice(0, opts?.limit).map(([key, value]) => [key, structuredClone(value)] as [string, T]),
  };
  function run(op: Operation, source = "first:global", now = start, protection?: Parameters<typeof accountOperation>[4]) {
    return accountOperation(kv, { account, op, source }, now, job => jobs.push(job), protection);
  }
  function summary(now = start) {
    const value = run({ kind: "summary" }, "control", now);
    if (!("usedCents" in value)) throw new Error("missing statement");
    return value;
  }
  return { account, kv, run, summary, jobs, writes: () => writes };
}

test("the free account budget spans shards, survives deletion and resets at UTC month boundaries", () => {
  const { run, summary } = ledger();
  run({ kind: "report", units: { requests: 2_400_000 } });
  run({ kind: "report", units: { requests: 1_600_000 } }, "second:shard-1");
  run({ kind: "purge", project: "first" }, "control");
  expect(() => run({ kind: "admit" }, "third:global")).toThrow("exhausted");
  expect(summary(start + 30 * day).availableCents).toBe(200);
});

test("storage is time weighted and absolute snapshots do not double charge", () => {
  const { run, summary } = ledger("pro");
  const op = { kind: "report", units: {}, snapshot: { database: 1e9, files: 2e9 } } as const;
  run(op);
  run(op, "first:global", start + day);
  run({ kind: "purge", project: "first" }, "control", start + 15 * day);
  run(op, "first:global", start + 16 * day);
  const total = summary(start + 29 * day);
  expect(total.storageCents).toBeCloseTo(20.5);
  expect(total.databaseBytes).toBe(0);
  expect(total.fileBytes).toBe(0);
});

test("connections and storage are pooled and cleanup always releases capacity", () => {
  const { run } = ledger();
  run({ kind: "report", units: {}, snapshot: { sockets: 100, database: 512 * 1024 ** 2 } });
  expect(() => run({ kind: "admit", connect: true }, "second:global")).toThrow("connection");
  expect(() => run({ kind: "admit", growth: 1 }, "second:global")).toThrow("storage");
  run({ kind: "report", units: {}, snapshot: { sockets: 99, database: 0 } });
  run({ kind: "admit", connect: true, growth: 1 }, "second:global");
});

test("shadow has no billing side effects, including after enforcement is enabled", () => {
  const { run, account, summary } = ledger("pro", "shadow");
  run({ kind: "report", units: { requests: 1e8 } });
  run({ kind: "admit" });
  expect(summary().spentCents).toBe(0);
  account.mode = "enforce";
  expect(summary().usedCents).toBe(0);
  expect(() => run({ kind: "limit", cents: 10 })).toThrow();
});

test("checkout replay, consent, hard cap, downgrade and stale configuration", () => {
  const { run, account, summary } = ledger("pro", "prepaid");
  const payment = { kind: "credit", payment: "cs_test_abcdef", cents: 500 } as const;
  run(payment);
  run(payment);
  run({ kind: "report", units: { requests: 60e6 } });
  expect(summary().balanceCents).toBe(500);
  expect(() => run({ kind: "admit" })).toThrow("exhausted");
  run({ kind: "limit", cents: 100 });
  expect(summary().spentCents).toBe(0);
  run({ kind: "report", units: { requests: 4e6 }, permit: (run({ kind: "admit" }) as AdmissionResult).permit });
  expect(summary().spentCents).toBe(100);
  expect(summary().balanceCents).toBe(400);
  expect(() => run({ kind: "admit" })).toThrow("exhausted");
  account.tier = "free";
  account.revision = 2;
  expect(summary().limitCents).toBe(0);
  account.tier = "pro";
  account.revision = 1;
  expect(summary().tier).toBe("free");
  expect(() => run({ kind: "limit", cents: 100 })).toThrow();
  run(payment, "control", start + day * 30);
  expect(summary().balanceCents).toBe(400);
});

test("function release days count once per UTC day and release", () => {
  const { run, summary } = ledger();
  const op = { kind: "report", units: { calls: 1 }, releases: ["release"] as string[] } as const;
  run(op);
  run(op);
  run(op, "first:global", start + day);
  expect(summary().units).toEqual({ releases: 2, calls: 3 });
});

test("simultaneous cross-project file reservations compete for one pool and expire", () => {
  const { run } = ledger();
  const hold = { kind: "reserve", id: "inflight", bytes: 300 * 1024 ** 2 } as const;
  run(hold);
  expect(() => run(hold, "second:global")).toThrow("storage");
  run({ kind: "report", units: {}, settled: [hold.id] });
  run(hold, "second:global");
  run(hold, "third:global", start + 300001);
});

test("settlement retries cannot charge for the same hub sequence twice or regress storage", () => {
  const { run, summary } = ledger();
  const report = { kind: "report", sequence: 2, units: { rowsWritten: 100 }, snapshot: { files: 9 } } as const;
  run(report);
  run(report);
  run({ ...report, sequence: 1, snapshot: { files: 2 } });
  run(report, "second:global");
  expect(summary().units?.rowsWritten).toBe(200);
  expect(summary().fileBytes).toBe(18);
});

test("rollout keeps idle storage and socket counts but starts a fresh bill", () => {
  const { account, run, summary } = ledger("free", "shadow");
  run({ kind: "report", units: { requests: 500000 }, snapshot: { files: 1000, sockets: 2 } });
  account.mode = "enforce";
  expect(summary()).toMatchObject({ fileBytes: 1000, connections: 2, usedCents: 0 });
  run({ kind: "report", units: {}, snapshot: { sockets: 1, files: 500 } });
  expect(summary()).toMatchObject({ fileBytes: 500, connections: 1 });
  expect(run({ kind: "projects" })).toMatchObject({ items: [{ operationCents: 0, fileBytes: 500 }] });
});

test("shared reservations expire without billing and settle exactly once", () => {
  const { run, summary } = ledger();
  const window = "abc";
  run({ kind: "admit", window, units: { requests: 1 } });
  expect(summary().availableCents).toBeCloseTo(199.9);
  expect(summary().usedCents).toBe(0);
  run({ kind: "admit", window, units: { requests: 1 } }, "other:global");
  expect(summary().availableCents).toBeCloseTo(199.8);
  const report = { kind: "report", window, sequence: 1, units: { requests: 200 } } as const;
  run(report);
  run(report);
  expect(summary().availableCents).toBeCloseTo(199.89);
  expect(summary(start + 185001).availableCents).toBeCloseTo(199.99);
  expect(summary(start + 185001).units?.requests).toBe(200);
});

test("a hot hub aggregates 10,000 reads and keeps precise per-unit totals", async () => {
  const { account, run, summary, writes } = ledger();
  const timers: (() => Promise<void>)[] = [];
  let admissions = 0, reports = 0, clock = 0;
  const batch = new UsageBatch(async (_, src, op) => {
    admissions++;
    const result = run(op, src);
    return result as AdmissionResult;
  }, async (_, src, op) => { run({ ...op, sequence: ++reports }, src); }, cb => timers.push(cb), () => clock);
  for (let i = 0; i < 10_000; i++) {
    const b = await batch.begin(account, "first:global", { requests: 1, hubRequests: 1 }, 0);
    const report = { kind: "report", units: { rowsRead: 5, activeMs: 1 } } as const;
    if (b) await batch.finish(b, report);
    else run({ ...report, sequence: ++reports });
  }
  clock += 251;
  for (const flush of timers) await flush();
  console.log({ admissions, reports, ledgerWrites: writes() });
  expect(admissions).toBeLessThan(100);
  expect(reports).toEqual(admissions);
  expect(writes()).toBeLessThan(300);
  const statement = summary();
  expect(statement.units).toEqual({ requests: 10_000, hubRequests: 10_000, rowsRead: 50_000, activeMs: 10_000 });
  expect(statement.usedCents).toBeCloseTo(0.763);
});

test("pay as you go shares Free credits, warns once, and needs fresh consent to reload", () => {
  const { account, run, summary, jobs } = ledger("free", "prepaid");
  run({ kind: "report", units: { requests: 2_000_000 } });
  account.tier = "payg";
  account.revision++;
  run({ kind: "limit", cents: 500 });
  run({ kind: "setup", token: "canceled" });
  run({ kind: "disable" });
  run({ kind: "enable", token: "canceled", method: "pm_token" });
  run({ kind: "report", units: { requests: 1_200_000 } });
  expect(summary().automatic).toBe(false);
  expect(jobs.map(j => j.threshold)).toEqual([50, 80]);
  run({ kind: "setup", token: "yes" });
  run({ kind: "enable", token: "yes", method: "pm_token" });
  run({ kind: "report", units: { requests: 800_000 } });
  expect(jobs.map(j => j.threshold)).toEqual([50, 80, 0, 100]);
  const auth = { kind: "authorize", id: jobs[2]!.id } as const;
  expect(run(auth)).toMatchObject({ method: "pm_token" });
  run({ kind: "limit", cents: 0 });
  expect(run(auth)).toMatchObject({ method: undefined });
  expect(summary().automatic).toBe(false);
  const paid = { kind: "credit", cents: 500, payment: "pi_topup123" } as const;
  run(paid); run(paid);
  expect(summary().balanceCents).toBe(500);
  const reverse = { ...paid, kind: "reverse", cents: 100 } as const;
  run(reverse); run(reverse);
  expect(summary().balanceCents).toBe(400);
  run({ ...reverse, cents: 500 });
  expect(summary().balanceCents).toBe(0);
  run({ ...reverse, payment: "cs_test_reversed" });
  run({ ...paid, payment: "cs_test_reversed" });
  expect(summary().balanceCents).toBe(400);
});

test("a Stripe renewal resets once, independently of the UTC month and stale snapshots", () => {
  const { account, run, summary } = ledger("pro", "prepaid");
  const end = start + 45 * day;
  account.periodStart = start + 15 * day;
  account.periodEnd = end;
  run({ kind: "report", units: { requests: 26e6 } }, "first:global", start + 17 * day);
  expect(summary(start + 33 * day).usedCents).toBe(1300);
  expect(() => run({ kind: "admit" }, "first:global", end)).toThrow("renewal");
  account.periodStart = end;
  account.periodEnd = end + 31 * day;
  account.revision++;
  expect(summary(end + 10).usedCents).toBe(0);
  run({ kind: "report", units: { requests: 20000 } }, "first:global", end + 20);
  account.periodStart = start + 15 * day;
  account.periodEnd = end;
  account.revision--;
  expect(summary(end + 30).usedCents).toBe(1);
  expect(summary(end + 30).periodEnd).toBe(end + 31 * day);
});

test("exact admission remains available for sparse traffic and near exhaustion", async () => {
  const { account, run, summary } = ledger();
  const batch = new UsageBatch(async (_, src, op) => {
    const result = run(op, src);
    return result as AdmissionResult;
  }, async () => { throw new Error("No batch expected"); }, () => { throw new Error("No idle timer expected"); });
  expect(await batch.begin(account, "first:global", { requests: 1 }, 1)).toMatchObject({ closed: true });
  run({ kind: "report", units: { requests: 3_999_998 } });
  expect(await batch.begin(account, "first:global", { requests: 1 }, 0)).toMatchObject({ closed: true });
  expect(summary().availableCents).toBe(0);
  await expect(batch.begin(account, "first:global", { requests: 1 }, 0)).rejects.toThrow("exhausted");
});

test("an in-flight batch closes exactly once across timer expiry and overlapping operations", async () => {
  const { account, run, summary } = ledger();
  let sent = 0;
  const timers: Array<() => Promise<void>> = [];
  const batch = new UsageBatch(async (_, src, op) => {
    const result = run(op, src);
    return result as AdmissionResult;
  }, async (_, src, op) => { run({ ...op, sequence: ++sent }, src); }, cb => timers.push(cb), () => clock);
  let clock = 0;
  const begin = () => batch.begin(account, "first:global", { messages: 1 }, 0);
  const first = await batch.begin(account, "first:global", { messages: 1 }, 1);
  expect(first.closed).toBe(true);
  const [a, b] = await Promise.all([begin(), begin()]);
  expect(a).toBe(b);
  clock += 251;
  await timers[0]!();
  expect(sent).toBe(0);
  await batch.finish(a!, { kind: "report", units: { rowsRead: 1 } });
  await batch.finish(b!, { kind: "report", units: { rowsRead: 2 } });
  await timers[0]!();
  expect(sent).toBe(1);
  expect(summary().units).toMatchObject({ messages: 3, rowsRead: 3 });
});

test("a late webhook with a newer delivery revision cannot reopen a paid period", () => {
  const { run, account, summary } = ledger("pro", "prepaid");
  const end = start + 30 * day;
  Object.assign(account, { periodStart: start, periodEnd: end });
  run({ kind: "credit", payment: "cs_renewal", cents: 500 });
  run({ kind: "limit", cents: 500 });
  Object.assign(account, { revision: 2, periodStart: end, periodEnd: end + 31 * day });
  const now = end + 1000;
  const permit = run({ kind: "admit" }, "first:global", now) as AdmissionResult;
  run({ kind: "report", units: { requests: 54e6 }, permit: permit.permit }, "first:global", now);
  Object.assign(account, { revision: 3, periodStart: start, periodEnd: end });
  expect(summary(now).periodEnd).toBe(end + 31 * day);
  expect(() => run({ kind: "admit" }, "first:global", now)).not.toThrow();
  Object.assign(account, { revision: 4, periodStart: end, periodEnd: end + 31 * day });
  expect(summary(now)).toMatchObject({ usedCents: 2700, spentCents: 200, balanceCents: 300 });
});

test("raising the cap cannot retroactively authorize an outstanding report", () => {
  const { run, summary } = ledger("pro", "prepaid");
  run({ kind: "credit", payment: "cs_latecharge", cents: 500 });
  run({ kind: "report", units: { requests: 49_999_990 } });
  const permit = run({ kind: "admit", units: { requests: 1 } }) as AdmissionResult;
  run({ kind: "limit", cents: 500 });
  run({ kind: "report", sequence: 1, units: { rowsWritten: 100000 }, permit: permit.permit });
  expect(summary()).toMatchObject({ balanceCents: 500, spentCents: 0 });
});

test("project ceilings include open grants across shards, and retained storage accrues independently", () => {
  const { run, summary } = ledger("pro", "prepaid");
  run({ kind: "project", project: "first", cents: 1 });
  run({ kind: "admit", units: { requests: 1 }, window: "one" });
  expect(() => run({ kind: "admit", units: { requests: 18_001 } }, "first:shard")).toThrow("Project");
  run({ kind: "report", window: "one", units: { requests: 22_000 }, snapshot: { database: 1e9 } });
  expect(summary().includedUsedCents).toBe(1);
  expect(() => run({ kind: "admit" })).toThrow("Project");
  run({ kind: "admit", units: { requests: 8_000 } }, "other:global");
  const page = run({ kind: "projects" }, "control", start + 15 * day);
  expect(page).toMatchObject({ items: [
    { id: "first", operationCents: 1.1, storageCents: 17.5, limitCents: 1 },
    { id: "other", operationCents: 0.4, storageCents: 0, limitCents: null },
  ] });
  run({ kind: "project", project: "first", cents: null });
  run({ kind: "admit", units: { requests: 1 } });
});

test("consented reload amount and cycle ceiling survive retries and re-enrollment", () => {
  const { run, jobs, summary } = ledger("pro", "prepaid");
  run({ kind: "limit", cents: 3000 });
  expect(() => run({ kind: "setup", token: "bad", cents: 1000, maximum: 4000 })).toThrow();
  function setup() {
    run({ kind: "setup", token: "yes", cents: 1000, maximum: 2000 });
    run({ kind: "enable", token: "yes", method: "pm_abc" });
  }
  setup();
  run({ kind: "report", units: { requests: 50e6 } });
  for (let i = 0; i < 2; i++) {
    const attempt = jobs.filter(j => !j.threshold)[i]!.id;
    expect(run({ kind: "authorize", id: attempt })).toMatchObject({ method: "pm_abc", cents: 1000 });
    const paid = { kind: "credit", cents: 1000, payment: "pi_reload_" + i, attempt } as const;
    run(paid); run(paid);
    expect(run({ kind: "authorize", id: attempt })).toMatchObject({ method: undefined });
    run({ kind: "admit", units: { requests: 20e6 } });
  }
  run({ kind: "disable" }); setup();
  expect(jobs.filter(j => !j.threshold)).toHaveLength(2);
  expect(summary()).toMatchObject({ attemptedCents: 2000, spentCents: 2000, balanceCents: 0 });
  expect(run({ kind: "history" }, "control", start + 31 * day)).toMatchObject({ items: [
    { kind: "payment" }, { kind: "payment" }, { kind: "period", spentCents: 2000 },
  ] });
});

test("late batch reports cannot spend next month's allowance", () => {
  const { run, summary } = ledger();
  const { permit } = run({ kind: "admit", units: { requests: 1 } }) as AdmissionResult;
  run({ kind: "report", sequence: 1, permit, units: { requests: 20000 } }, "first:global", start + day * 31);
  expect(summary().usedCents).toBe(0);
  expect(run({ kind: "history" })).toMatchObject({ items: [{ kind: "period", lateCents: 1 }] });
});

test("single-use read receipts survive lost acknowledgements without duplicate debits", () => {
  const { run, summary } = ledger("payg", "prepaid");
  run({ kind: "limit", cents: 500 });
  run({ kind: "credit", cents: 500, payment: "cs_access" });
  run({ kind: "report", units: { requests: 4e6 } });
  const { permit } = run({ kind: "admit", window: "once", units: { requests: 1 } }) as AdmissionResult;
  const op = { kind: "report", window: "once", permit, direct: true, units: { requests: 1000 } } as const;
  run(op);
  run({ ...op, sequence: 42 });
  expect(summary().spentCents).toBeCloseTo(0.05);
});

test("daily Free slices are shared, expire at UTC midnight and leave paid plans independent", () => {
  const { kv, run } = ledger();
  const slice = allocateSlice(kv, 1, 1000, start);
  expect(() => allocateSlice(kv, 1, 1, start)).toThrow("Daily");
  const op = { kind: "admit", units: { requests: 1 } } as const;
  kv.put("allocation", { ...slice, sequence: 1 });
  run(op, "first:global", start, { daily: 1 });
  run(op, "first:global", start, { daily: 1 });
  expect(() => run(op, "first:global", start, { daily: 0 })).toThrow("paused");
  expect(allocateSlice(kv, 1, 1000, start + day).day).toBe(slice.day + 1);
  ledger("pro").run(op, "first:global", start, { daily: 0 });
});

test("idle warning and reversible pause preserve data and stop growth", () => {
  const { run, jobs } = ledger();
  const usage = (op: Operation, days: number) => run(op, "first:global", start + day * days, { idle: true });
  usage({ kind: "report", units: {}, snapshot: { database: 10000 } }, 0);
  usage({ kind: "summary" }, 60);
  usage({ kind: "summary" }, 61);
  expect(usage({ kind: "summary" }, 90)).toMatchObject({ paused: true, databaseBytes: 10000 });
  expect(jobs.map(j => j.threshold)).toEqual([-1, -2]);
  expect(() => usage({ kind: "admit", growth: 1 }, 90)).toThrow("Inactive");
  expect(usage({ kind: "restore" }, 90)).toMatchObject({ paused: false, databaseBytes: 10000 });
  usage({ kind: "admit" }, 91);
});

test("a delayed purge restores storage spend from deletion time, including across renewal", () => {
  const { run, summary } = ledger("payg", "prepaid");
  run({ kind: "credit", payment: "cs_deletion", cents: 500 });
  run({ kind: "limit", cents: 500 });
  run({ kind: "report", snapshot: { database: 1e9 }, units: { requests: 4e6 } });
  const deletedAt = start + day * 15;
  expect(summary(start + day * 30).previous?.spentCents).toBe(35);
  const purge = { kind: "purge", project: "first", deletedAt } as const;
  run(purge, "control", start + day * 32);
  run(purge, "control", start + day * 33);
  expect(summary(start + day * 34)).toMatchObject({
    previous: { spentCents: 17.5 }, balanceCents: 482.5, databaseBytes: 0, storageCents: 0, includedUsedCents: 0,
  });
});

test("project release-days survive A-B-A and out-of-order delivery across hubs", () => {
  const { run, summary } = ledger("pro");
  const date = Math.floor(start / day);
  for (const [id, hub, at] of [["a", "global", date], ["b", "global", date],
    ["a", "other", date], ["a", "global", date + 1], ["a", "global", date]] as const) {
    run({ kind: "report", units: {}, releases: [{ id, day: at }] }, "first:" + hub, start + 2 * day);
  }
  expect(summary().units?.releases).toBe(3);
  expect(summary().usedCents).toBeCloseTo(1.5);
});

test("an expired reservation releases the money but can still settle exactly once", () => {
  const { run, summary } = ledger();
  const { permit } = run({ kind: "admit", window: "tail", units: { requests: 1 } }) as AdmissionResult;
  expect(summary(start + 190_000).availableCents).toBe(200);
  const report = { kind: "report", window: "tail", direct: true, sequence: 10, permit, units: { requests: 500 } } as const;
  run(report, "first:global", start + 240_000);
  run(report, "first:global", start + 300_000);
  expect(summary().units?.requests).toBe(500);
});

test("late direct settlement goes into the closed statement without debiting the new cycle", () => {
  const { run, summary } = ledger();
  const { permit } = run({ kind: "admit", window: "old", units: { requests: 1 } }) as AdmissionResult;
  summary(start + 31 * day);
  const report = { kind: "report", window: "old", direct: true, permit, units: { requests: 1000 } } as const;
  run(report); run(report);
  expect(summary().usedCents).toBe(0);
  expect(run({ kind: "history" })).toMatchObject({ items: [{ lateCents: 0.05 }] });
});

test("Free accounts check storage and sockets before allocating, and a lost slice response is replayable", () => {
  const { run, kv } = ledger();
  run({ kind: "report", units: {}, snapshot: { sockets: 100, database: 512 * 1024 ** 2 } });
  expect(() => run({ kind: "admit", growth: 1 }, "first:global", start, { daily: 2 })).toThrow("storage");
  expect(() => run({ kind: "admit", connect: true }, "first:global", start, { daily: 2 })).toThrow("connection");
  const request = { holder: "a", sequence: 1, day: Math.floor(start / day) };
  const grant = allocateSlice(kv, 2, 1000, start, request);
  expect(allocateSlice(kv, 2, 1000, start, request)).toEqual(grant);
  expect(allocateSlice(kv, 2, 1000, start, { ...request, holder: "b" })).toEqual(grant);
  expect(() => allocateSlice(kv, 2, 1000, start, { ...request, holder: "c" })).toThrow("Daily");
});

test("socket reconciliation clears only missing older connections in the reporting hub", () => {
  const { run, summary } = ledger();
  for (const id of ["global:gone", "global:live", "other:live"])
    run({ kind: "admit", connect: true }, "first:ws:" + id);
  run({ kind: "admit", connect: true }, "first:ws:global:joining", start + 1000);
  const repair = { kind: "sockets", active: ["live"], before: start + 500 } as const;
  expect(run({ ...repair, active: [...repair.active] }, "first:ws:global", start + 1500)).toMatchObject({ socketsPending: true });
  expect(summary().connections).toBe(3);
  run({ kind: "report", units: {}, snapshot: { sockets: 0 } }, "first:ws:global:live");
  run({ kind: "sockets", active: ["live"], before: start + 2000 }, "first:ws:global", start + 5000);
  expect(summary().connections).toBe(1);
});

test("socket cleanup from a preview hub releases the slot inherited by the live ledger", () => {
  const { account, run, summary } = ledger("free", "shadow");
  run({ kind: "admit", connect: true }, "first:ws:a:gone");
  run({ kind: "admit", connect: true }, "first:ws:a%3Ab:open");
  account.mode = "enforce";
  expect(summary().connections).toBe(2);
  account.mode = "shadow";
  run({ kind: "sockets", before: start + 500, active: [] }, "first:ws:a", start + 1000);
  account.mode = "enforce";
  expect(summary(start + 1000).connections).toBe(1);
});

test("skipped reloads free the attempt and processing payments poll the same intent", async () => {
  const { run, jobs, kv, summary } = ledger("payg", "prepaid");
  run({ kind: "limit", cents: 2000 });
  run({ kind: "setup", token: "explicit", cents: 500, maximum: 500 });
  run({ kind: "enable", token: "explicit", method: "pm_local" });
  run({ kind: "admit", units: { requests: 3_200_000 } });
  const reloads = () => jobs.filter(job => !job.threshold);
  const first = reloads()[0]!;
  kv.put("job:" + first.id, { ...first, created: Date.now() });
  run({ kind: "credit", cents: 500, payment: "cs_manual" });
  const storage = { kv, transactionSync: (fn: () => unknown) => fn(), getAlarm: async () => null, setAlarm: async () => {} };
  const ctx = { storage, blockConcurrencyWhile: (fn: () => Promise<void>) => fn() } as unknown as DurableObjectState;
  const service = new LiveUsage(ctx, { DURANGO_CONTROL_PLANE_URL: "https://test.invalid", DURANGO_LIVE_CONTROL_SECRET: "test" } as never);
  const original = globalThis.fetch;
  let reply = { skipped: true } as Record<string, unknown>;
  try {
    globalThis.fetch = (async () => Response.json(reply)) as unknown as typeof fetch;
    expect(run({ kind: "authorize", id: first.id })).toMatchObject({ method: undefined });
    await service.alarm();
    expect(summary()).toMatchObject({ attemptedCents: 0, automatic: true });
    run({ kind: "admit", units: { requests: 10_400_000 } });
    expect(reloads().length).toBe(2);
    const next = reloads()[1]!;
    const key = "job:" + next.id;
    kv.put(key, { ...next, created: Date.now() });
    expect(run({ kind: "authorize", id: next.id })).toMatchObject({ method: "pm_local" });
    reply = { pending: "pi_processing" };
    await service.alarm();
    expect(kv.get(key)).toMatchObject({ intent: "pi_processing" });
    expect(summary().attemptedCents).toBe(500);
    reply = { failed: true };
    await service.alarm();
    expect(kv.get(key)).toBeUndefined();
    expect(summary()).toMatchObject({ automatic: false, reloadFailed: true, attemptedCents: 500 });
  } finally {
    globalThis.fetch = original;
  }
});

test("disabling reload before first activation does not cut off preview reports", () => {
  const { account, run, summary, kv } = ledger("free", "shadow");
  run({ kind: "report", units: { requests: 2 } });
  // The control plane routes revocations to the live ledger even during rollback.
  account.mode = "enforce";
  expect(run({ kind: "disable" })).toMatchObject({ ok: true });
  account.mode = "shadow";
  run({ kind: "report", units: { requests: 3 } });
  expect(summary().units?.requests).toBe(5);
  expect(kv.get("live")).toBeUndefined();
});

test("project pages include idle storage after activation without importing preview charges", () => {
  const { account, run, summary } = ledger("free", "shadow");
  for (let i = 0; i < 102; i++) {
    run({ kind: "report", units: { requests: 3 }, snapshot: { files: 1000000 } }, "p" + (100 + i) + ":global");
  }
  account.mode = "enforce";
  summary(start + day);
  run({ kind: "report", units: { requests: 1 }, snapshot: { files: 100 } }, "p100:global", start + day);
  run({ kind: "project", project: "p202", cents: 0 }, "control", start + day);
  function page(after?: string) {
    const result = run({ kind: "projects", after }, "control", start + day * 2);
    if (!("items" in result) || !result.items) throw new Error("missing page");
    return result;
  }
  const first = page();
  expect(first.after).toBe("p199");
  const second = page(first.after);
  expect(second.after).toBeUndefined();
  expect(second.items).toMatchObject([{ id: "p200" }, { id: "p201" }, { id: "p202", limitCents: 0 }]);
  expect(first.items![0]).toMatchObject({ id: "p100", fileBytes: 100, units: { requests: 1 } });
  expect(first.items![1]).toMatchObject({ id: "p101", fileBytes: 1000000, units: {}, operationCents: 0 });
  const rows = [...first.items!, ...second.items!] as { storageCents: number; fileBytes: number }[];
  const total = summary(start + day * 2);
  expect(rows.reduce((n, p) => n + p.fileBytes, 0)).toBe(total.fileBytes!);
  expect(rows.reduce((n, p) => n + p.storageCents, 0)).toBeCloseTo(total.storageCents!, 6);
});

test("hot read recovery bills the latest cumulative grant once without replaying stale gauges", async () => {
  const { account, kv, run, summary } = ledger("scale");
  const src = "first:global";
  const checkpoint = new ReadCheckpoint(kv);
  const callbacks: (() => Promise<void>)[] = [];
  let clock = 0, reports = 0;
  const batch = new UsageBatch(async (_, source, op) => run(op, source) as AdmissionResult,
    async (a, source, op) => {
      run({ ...op, sequence: ++reports }, source);
      if (op.window) checkpoint.discard(op.window);
      checkpoint.ack(a, source, op);
    }, cb => callbacks.push(cb), () => clock, (a, source, op) => checkpoint.save(a, source, op, 100));
  const read = async (id: string, day = 1) => {
    const window = await batch.begin(account, src, { requests: 1 }, 0);
    await batch.finish(window, {
      kind: "report", units: { calls: 1, rowsRead: 2 }, releases: [{ day, id }], snapshot: { database: 100 },
    });
  };
  await read("a");
  for (let i = 0; i < 50; i++) await read("a");
  expect(reports).toBe(1);
  expect(kv.list({ prefix: "readWindow:" })).toHaveLength(1);
  await read("a", 2);
  expect(reports).toBe(2);
  expect(kv.list({ prefix: "readWindow:" })).toHaveLength(0);
  await read("b", 2);
  await read("b", 2);
  await read("b", 2);
  expect(reports).toBe(3);
  // A freeing request bypasses admission and can shrink the gauge while
  // the read window is idle. The eventual read report must leave it alone.
  run({ kind: "report", units: {}, snapshot: { database: 50 } }, src);
  // No more foreground calls and a missing idle callback. The durable
  // wakeup settles first. A late callback cannot deliver a second report.
  clock += 300;
  await batch.flushReads();
  expect(reports).toBe(4);
  await batch.flushReads();
  for (const flush of callbacks.splice(0)) await flush();
  expect(reports).toBe(4);
  expect(summary().databaseBytes).toBe(50);
  await read("b", 2);
  // Simulate eviction without running the pending timer.
  run({ kind: "report", units: {}, snapshot: { database: 200 } }, src);
  new ReadCheckpoint(kv).recover();
  const pending = [...kv.list<{ op: Operation }>({ prefix: "usage:readWindow:" })];
  expect(pending).toHaveLength(1);
  run(pending[0]![1].op, src);
  run(pending[0]![1].op, src);
  expect(summary().units).toMatchObject({ calls: 56, requests: 56, rowsRead: 112, releases: 3 });
  expect(summary().databaseBytes).toBe(200);
});

test("usage RPC deadlines are released on success, failure and transport exceptions", async () => {
  const { account } = ledger("scale");
  const schedule = globalThis.setTimeout, cancel = globalThis.clearTimeout;
  const outstanding = new Set<unknown>();
  try {
    globalThis.setTimeout = ((callback: () => void, ms: number) => {
      const timer = schedule(callback, ms);
      if (ms === 5000) outstanding.add(timer);
      return timer;
    }) as typeof setTimeout;
    globalThis.clearTimeout = ((timer: ReturnType<typeof setTimeout>) => {
      outstanding.delete(timer);
      cancel(timer);
    }) as typeof clearTimeout;
    for (const status of [200, 503, 0]) {
      const env = { LIVE_USAGE: { idFromName: () => 1, get: () => ({
        fetch: async () => {
          expect(outstanding.size).toBe(1);
          if (!status) throw new Error("transport");
          return Response.json({}, { status });
        },
      }) } } as unknown as Parameters<typeof meter>[0];
      const call = meter(env, account, { kind: "summary" });
      if (status === 200) await call;
      else await expect(call).rejects.toThrow();
      expect(outstanding.size).toBe(0);
    }
  } finally {
    globalThis.setTimeout = schedule;
    globalThis.clearTimeout = cancel;
  }
});
