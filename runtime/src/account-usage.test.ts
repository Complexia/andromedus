import { Database } from "bun:sqlite";
import { ReadCheckpoint } from "./read-checkpoint";
import { UsageBatch } from "./usage-batch";
import { expect, test } from "bun:test";
import { LiveUsage, meter, allocateSlice, accountOperation, type UsageAccount, type Operation, type AdmissionResult } from "./account-usage";
import { BufferedHubBudget, chargeHub, dailyHostedLimits, hubDailyLimits } from "./hosted-budgets";
import { dividePerHubCeiling, perHubMonthlyEventsLimit, projectHubSlots, resolvePerHubLimits, resolveProjectLimits } from "./limits";
import { scaleHubSpendCap, updateBudget } from "./payer-budget";
import type { LiveSql } from "./hub-core";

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
  run({ kind: "report", units: { requests: 8_400_000 } });
  run({ kind: "report", units: { requests: 1_600_000 } }, "second:shard-1");
  run({ kind: "purge", project: "first" }, "control");
  expect(() => run({ kind: "admit" }, "third:global")).toThrow("exhausted");
  expect(summary(start + 30 * day).availableCents).toBe(500);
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
  run({ kind: "report", units: {}, snapshot: { sockets: 100, database: 2 * 1024 ** 3 } });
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
  const hold = { kind: "reserve", id: "inflight", bytes: 1200 * 1024 ** 2 } as const;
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
  expect(summary().availableCents).toBeCloseTo(499.9);
  expect(summary().usedCents).toBe(0);
  run({ kind: "admit", window, units: { requests: 1 } }, "other:global");
  expect(summary().availableCents).toBeCloseTo(499.8);
  const report = { kind: "report", window, sequence: 1, units: { requests: 200 } } as const;
  run(report);
  run(report);
  expect(summary().availableCents).toBeCloseTo(499.89);
  expect(summary(start + 185001).availableCents).toBeCloseTo(499.99);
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
  clock = batch.nextFlushAt()! + 1;
  for (const flush of timers.splice(0)) await flush();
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
  run({ kind: "report", units: { requests: 5_000_000 } });
  account.tier = "payg";
  account.revision++;
  run({ kind: "limit", cents: 500 });
  run({ kind: "setup", token: "canceled" });
  run({ kind: "disable" });
  run({ kind: "enable", token: "canceled", method: "pm_token" });
  run({ kind: "report", units: { requests: 3_000_000 } });
  expect(summary().automatic).toBe(false);
  expect(jobs.map(j => j.threshold)).toEqual([50, 80]);
  run({ kind: "setup", token: "yes" });
  run({ kind: "enable", token: "yes", method: "pm_token" });
  run({ kind: "report", units: { requests: 2_000_000 } });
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
  run({ kind: "report", units: { requests: 9_999_998 } });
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
  clock = batch.nextFlushAt()! + 1;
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
  run({ kind: "report", units: { requests: 10e6 } });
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
  run({ kind: "report", snapshot: { database: 1e9 }, units: { requests: 10e6 } });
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
  expect(summary().usedCents).toBe(0);
});

test("an expired reservation releases the money but can still settle exactly once", () => {
  const { run, summary } = ledger();
  const { permit } = run({ kind: "admit", window: "tail", units: { requests: 1 } }) as AdmissionResult;
  expect(summary(start + 190_000).availableCents).toBe(500);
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
  run({ kind: "report", units: {}, snapshot: { sockets: 100, database: 2 * 1024 ** 3 } });
  expect(() => run({ kind: "admit", growth: 1 }, "first:global", start, { daily: 2 })).toThrow("storage");
  expect(() => run({ kind: "admit", connect: true }, "first:global", start, { daily: 2 })).toThrow("connection");
  const request = { holder: "a", sequence: 1, day: Math.floor(start / day) };
  const grant = allocateSlice(kv, 2, 1000, start, request);
  expect(allocateSlice(kv, 2, 1000, start, request)).toEqual(grant);
  expect(allocateSlice(kv, 2, 1000, start, { ...request, holder: "b" })).toEqual(grant);
  expect(() => allocateSlice(kv, 2, 1000, start, { ...request, holder: "c" })).toThrow("Daily");
});

test("close acknowledgements track remaining project sockets across duplicate reports", () => {
  const { run, summary } = ledger();
  for (const id of ["first:ws:global:lost", "first:ws:global:last", "second:ws:global:open"])
    run({ kind: "admit", connect: true }, id);
  const close = { kind: "report", units: {}, snapshot: { sockets: 0 } } as const;
  expect(run(close, "first:ws:global:last")).toMatchObject({ socketsPending: true });
  expect(run(close, "first:ws:global:last")).toMatchObject({ socketsPending: true });
  run({ kind: "sockets", active: [], before: start + 1 }, "first:ws:global", start + 2);
  expect(run(close, "first:ws:global:lost")).toMatchObject({ socketsPending: false });
  expect(summary().connections).toBe(1);
  expect(run(close, "second:ws:global:open")).toMatchObject({ socketsPending: false });
  expect(summary().connections).toBe(0);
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
  run({ kind: "admit", units: { requests: 8_000_000 } });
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
    async (a, source, op, _cold, hasReadRow) => {
      run({ ...op, sequence: ++reports }, source);
      if (op.window && hasReadRow) checkpoint.discard(op.window);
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

test("period rollover prunes expired unsettled receipts, old release markers, stale late keys and stale free slices", () => {
  const { kv, run } = ledger("pro", "enforce");
  // Day 1: create an unsettled receipt (expires at +185s, moved to :unsettled: on day 2) and an old release marker.
  const { permit: month1Permit } = run({ kind: "admit", window: "old-win", units: { requests: 1 } }, "first:global", start) as AdmissionResult;
  run({ kind: "report", units: { calls: 1 }, releases: [{ day: Math.floor(start / day), id: "rel-old" }] }, "first:global", start + day);
  // Day 29 (within 7 days of rollover): create a recent unsettled receipt and recent release marker.
  run({ kind: "admit", window: "recent-win", units: { requests: 1 } }, "first:global", start + 29 * day);
  run({ kind: "report", units: { calls: 1 }, releases: [{ day: Math.floor((start + 29 * day) / day), id: "rel-recent" }] }, "first:global", start + 29 * day + 200_000);

  expect([...kv.list({ prefix: "live:unsettled:" })].map(([k]) => k)).toEqual([
    "live:unsettled:first:global:old-win",
    "live:unsettled:first:global:recent-win",
  ]);
  expect([...kv.list({ prefix: "live:release:" })]).toHaveLength(2);

  // Month 2 rollover (day 31): old receipt and old release marker are pruned; recent ones survive for idempotency.
  run({ kind: "summary" }, "control", start + 31 * day);
  expect([...kv.list({ prefix: "live:unsettled:" })].map(([k]) => k)).toEqual([
    "live:unsettled:first:global:recent-win",
  ]);
  expect([...kv.list({ prefix: "live:release:" })].map(([k]) => k)).toEqual([
    "live:release:first:" + Math.floor((start + 29 * day) / day) + ":rel-recent",
  ]);

  // Late report for month 1 arrives during month 2 -> creates live:late:<month1>.
  run({ kind: "report", sequence: 10, permit: month1Permit, units: { requests: 20_000 } }, "first:global", start + 32 * day);
  expect([...kv.list({ prefix: "live:late:" })]).toHaveLength(1);
  expect(run({ kind: "history" }, "control", start + 32 * day)).toMatchObject({
    items: [{ kind: "period", lateCents: 1 }],
  });

  // Month 3 rollover (day 62): recent-win, rel-recent, and live:late:<month1> are all pruned,
  // while month 1's folded lateCents remains intact in history!
  run({ kind: "summary" }, "control", start + 62 * day);
  expect([...kv.list({ prefix: "live:unsettled:" })]).toHaveLength(0);
  expect([...kv.list({ prefix: "live:release:" })]).toHaveLength(0);
  expect([...kv.list({ prefix: "live:late:" })]).toHaveLength(0);
  expect(run({ kind: "history" }, "control", start + 62 * day)).toMatchObject({
    items: [
      { kind: "period", lateCents: 1 },
      { kind: "period", lateCents: 0 },
    ],
  });

  // Global free slice allocator prunes previous-day slice:* entries on UTC day rollover.
  const sliceKv = ledger().kv;
  const d0 = Math.floor(start / day);
  allocateSlice(sliceKv, 10, 1000, start, { holder: "h1", day: d0, sequence: 1 });
  allocateSlice(sliceKv, 10, 1000, start, { holder: "h2", day: d0, sequence: 1 });
  expect([...sliceKv.list({ prefix: "slice:" })]).toHaveLength(2);
  allocateSlice(sliceKv, 10, 1000, start + day, { holder: "h3", day: d0 + 1, sequence: 1 });
  expect([...sliceKv.list({ prefix: "slice:" })].map(([k]) => k)).toEqual(["slice:h3"]);
});

test("downgrading or expiring from Pro/Scale to Free/PAYG resets includedUsed cleanly without double-billing storage", () => {
  // 1. Mid-period Pro ($25) -> Free ($5) with $10 used and 1 GB DB storage.
  const proToFree = ledger("pro", "prepaid");
  proToFree.account.periodStart = start;
  proToFree.account.periodEnd = start + 30 * day;
  proToFree.run({ kind: "report", units: { requests: 20_000_000 }, snapshot: { database: 1e9 } }, "first:global", start);
  expect(proToFree.summary(start + 15 * day).includedUsedCents).toBeGreaterThan(1000);

  proToFree.account.tier = "free";
  proToFree.account.revision = 2;
  proToFree.account.periodStart = undefined;
  proToFree.account.periodEnd = undefined;
  const afterFree = proToFree.summary(start + 15 * day);
  expect(afterFree.tier).toBe("free");
  expect(afterFree.includedCents).toBe(500);
  expect(afterFree.includedUsedCents).toBe(0);
  expect(afterFree.availableCents).toBe(500);
  expect(afterFree.storageCents).toBe(0);
  // Downgraded user is NOT locked out with 429 and gets fresh Free allowance.
  expect(() => proToFree.run({ kind: "admit", units: { requests: 1 } }, "first:global", start + 15 * day)).not.toThrow();
  // Closed Pro period is preserved in history.
  expect(proToFree.run({ kind: "history" }, "control", start + 15 * day)).toMatchObject({
    items: [{ kind: "period", tier: "pro" }],
  });

  // 2. Expired Scale ($99) subscription -> PAYG ($5) past periodEnd preserves balance and resets includedUsed.
  const scaleToPayg = ledger("scale", "prepaid");
  scaleToPayg.account.periodStart = start;
  scaleToPayg.account.periodEnd = start + 30 * day;
  scaleToPayg.run({ kind: "credit", cents: 500, payment: "cs_scale_bal" }, "control", start);
  scaleToPayg.run({ kind: "limit", cents: 500 }, "control", start);
  scaleToPayg.run({ kind: "report", units: { requests: 80_000_000 } }, "first:global", start + day);
  expect(scaleToPayg.summary(start + 2 * day).includedUsedCents).toBe(4000);

  scaleToPayg.account.tier = "payg";
  scaleToPayg.account.revision = 2;
  scaleToPayg.account.periodStart = undefined;
  scaleToPayg.account.periodEnd = undefined;
  const afterPayg = scaleToPayg.summary(start + 31 * day);
  expect(afterPayg.tier).toBe("payg");
  expect(afterPayg.includedCents).toBe(500);
  expect(afterPayg.includedUsedCents).toBe(0);
  expect(afterPayg.balanceCents).toBe(500);
  expect(afterPayg.availableCents).toBe(1000);
  expect(() => scaleToPayg.run({ kind: "admit", units: { requests: 1 } }, "first:global", start + 31 * day)).not.toThrow();

  // 3. Mid-period Scale ($99) -> Pro ($25) clamps includedUsed to Pro's $25 allowance (never > 100%).
  const scaleToPro = ledger("scale", "prepaid");
  scaleToPro.account.periodStart = start;
  scaleToPro.account.periodEnd = start + 30 * day;
  scaleToPro.run({ kind: "credit", cents: 500, payment: "cs_scale_pro" }, "control", start);
  scaleToPro.run({ kind: "limit", cents: 500 }, "control", start);
  scaleToPro.run({ kind: "report", units: { requests: 80_000_000 } }, "first:global", start + day);
  scaleToPro.account.tier = "pro";
  scaleToPro.account.revision = 2;
  const afterPro = scaleToPro.summary(start + 2 * day);
  expect(afterPro.includedCents).toBe(2500);
  expect(afterPro.includedUsedCents).toBe(2500);
  expect(afterPro.availableCents).toBe(500);

  // 4. Free <-> PAYG toggling still shares the $5 allowance (cannot farm credits).
  const freePayg = ledger("free", "prepaid");
  freePayg.run({ kind: "report", units: { requests: 2_000_000 } });
  freePayg.account.tier = "payg";
  freePayg.account.revision = 2;
  expect(freePayg.summary().includedUsedCents).toBe(100);
  freePayg.account.tier = "free";
  freePayg.account.revision = 3;
  expect(freePayg.summary().includedUsedCents).toBe(100);
});

test("payg tier gets paid daily ceilings and multi-shard hubs divide daily/monthly/provider caps fairly", () => {
  // 1. Tier daily ceilings distinguish sandbox < free < payg < pro < scale.
  const sandbox = dailyHostedLimits({ isAnonymous: true });
  const free = dailyHostedLimits({ isAnonymous: false, tier: "free" });
  const payg = dailyHostedLimits({ isAnonymous: false, tier: "payg" });
  const pro = dailyHostedLimits({ isAnonymous: false, tier: "pro" });
  const scale = dailyHostedLimits({ isAnonymous: false, tier: "scale" });
  expect(sandbox.attempts).toBe(5_000);
  expect(free.attempts).toBe(25_000);
  expect(payg.attempts).toBe(250_000);
  expect(pro.attempts).toBe(1_000_000);
  expect(scale.attempts).toBe(10_000_000);
  expect(payg.requests).toBeGreaterThan(free.requests);
  expect(payg.bytes).toBeGreaterThan(free.bytes);
  expect(payg.deploys).toBeGreaterThan(free.deploys);

  // 2. Single-hub vs multi-shard daily attempt/download & monthly event scaling.
  expect(projectHubSlots(1)).toBe(1);
  expect(projectHubSlots(4)).toBe(5);
  expect(projectHubSlots(64)).toBe(65);
  expect(dividePerHubCeiling(100_000, 1)).toBe(100_000);
  expect(dividePerHubCeiling(100_000, 4)).toBe(20_000);

  const proLimits = resolveProjectLimits("pro");
  expect(perHubMonthlyEventsLimit(proLimits) * projectHubSlots(proLimits.maxShards)).toBeLessThanOrEqual(proLimits.monthlyEvents);
  expect(resolvePerHubLimits(resolveProjectLimits("free", { maxShards: 1 })).monthlyEvents).toBe(100_000);

  const singleHubPro = hubDailyLimits({ isAnonymous: false, tier: "pro", limits: { maxShards: 1 } });
  expect(singleHubPro.attempts).toBe(1_000_000);
  const shardedPro = hubDailyLimits({ isAnonymous: false, tier: "pro", limits: { maxShards: 64 }, hub: "shard-0" });
  expect(shardedPro.attempts * 65).toBeLessThanOrEqual(pro.attempts);
  expect(shardedPro.requests * 65).toBeLessThanOrEqual(pro.requests);
  expect(shardedPro.bytes * 65).toBeLessThanOrEqual(pro.bytes);

  // Verify BufferedHubBudget and chargeHub enforce divided per-hub attempt ceilings.
  const db = new Database(":memory:");
  db.run("CREATE TABLE _live_meta (key TEXT PRIMARY KEY, value TEXT)");
  const sql: LiveSql = {
    exec: (q: string, ...p: unknown[]) => db.query(q).all(...(p as never[])) as never[],
    transactionSync: (fn) => db.transaction(fn)(),
  };
  const shardedFree = { isAnonymous: false, tier: "free" as const, limits: { maxShards: 4 }, hub: "shard-1" };
  const shardedPayg = { isAnonymous: false, tier: "payg" as const, limits: { maxShards: 4 }, hub: "shard-1" };
  const today = Math.floor(start / day);
  // Seed at free sharded per-hub ceiling (25_000 / 5 = 5_000).
  sql.exec("INSERT INTO _live_meta VALUES (?, ?)", "hosted_daily:attempts", JSON.stringify({ day: today, count: 5_000, bytes: 0 }));
  expect(() => chargeHub(sql, shardedFree, "attempts", start)).toThrow(/Daily function attempts/);
  // Same 5_000 count is well below PAYG sharded ceiling (250_000 / 5 = 50_000).
  const buffered = new BufferedHubBudget(sql);
  expect(() => buffered.charge(shardedPayg, "attempts", start)).not.toThrow();
  buffered.flush();

  // 3. Central payer-budget enforces project + subject caps across shards atomically with zero partial debits.
  const payerDb = new Database(":memory:");
  const payerSql: LiveSql = {
    exec: (q: string, ...p: unknown[]) => payerDb.query(q).all(...(p as never[])) as never[],
    transactionSync: (fn) => payerDb.transaction(fn)(),
  };
  expect(scaleHubSpendCap(100, 4)).toBe(20);
  expect(scaleHubSpendCap(100, 1)).toBe(100);

  // Shard-0 reserves 5c for subject "alice" on project "proj-1" (subjectLimit=5, projectLimit=8, payerLimit=20).
  expect(updateBudget(payerSql, {
    payer: "p1", day: today, id: "r1", limit: 20, maximum: 5,
    project: "proj-1", projectLimit: 8, subject: "alice", subjectLimit: 5,
  }, start)).toBe(true);
  // Shard-1 attempts another 5c for the SAME subject "alice" -> rejected by shared subjectLimit!
  expect(updateBudget(payerSql, {
    payer: "p1", day: today, id: "r2", limit: 20, maximum: 5,
    project: "proj-1", projectLimit: 8, subject: "alice", subjectLimit: 5,
  }, start)).toBe(false);
  // Rejection did not debit payer or project: "bob" can still spend 3c (bringing project to 8/8).
  expect(updateBudget(payerSql, {
    payer: "p1", day: today, id: "r3", limit: 20, maximum: 3,
    project: "proj-1", projectLimit: 8, subject: "bob", subjectLimit: 5,
  }, start)).toBe(true);
  // Shard-2 attempts 1c for "carol" on proj-1 -> rejected by shared projectLimit (8/8)!
  expect(updateBudget(payerSql, {
    payer: "p1", day: today, id: "r4", limit: 20, maximum: 1,
    project: "proj-1", projectLimit: 8, subject: "carol", subjectLimit: 5,
  }, start)).toBe(false);
  // Settling r1 at 2c refunds 3c across payer, project, and alice!
  expect(updateBudget(payerSql, {
    payer: "p1", day: today, id: "r1", limit: 20, maximum: 5, charged: 2,
    project: "proj-1", projectLimit: 8, subject: "alice", subjectLimit: 5,
  }, start)).toBe(true);
  // Duplicate settlement rejected.
  expect(updateBudget(payerSql, {
    payer: "p1", day: today, id: "r1", limit: 20, maximum: 5, charged: 2,
    project: "proj-1", projectLimit: 8, subject: "alice", subjectLimit: 5,
  }, start)).toBe(false);
  // Alice can now spend the refunded 3c on shard-3.
  expect(updateBudget(payerSql, {
    payer: "p1", day: today, id: "r5", limit: 20, maximum: 3,
    project: "proj-1", projectLimit: 8, subject: "alice", subjectLimit: 5,
  }, start)).toBe(true);

  db.close();
  payerDb.close();
});

test("UsageBatch.flushIfDue keeps an active window open under continuous traffic and closes once idle", async () => {
  let now = 1_000_000;
  let admissions = 0;
  let reports = 0;
  const scheduled: Array<() => Promise<void>> = [];
  const batch = new UsageBatch(
    async () => {
      admissions++;
      return { grant: 100_000 };
    },
    async () => {
      reports++;
    },
    (cb) => {
      scheduled.push(cb);
    },
    () => now,
  );
  const account = { owner: "o-active", tier: "pro" as const, mode: "enforce" as const, revision: 1 };

  // Seed hot traffic (two calls 100ms apart so window stays open)
  const w0 = await batch.begin(account, "p:global", { requests: 1 }, 0);
  await batch.finish(w0, { kind: "report", units: {} });
  now += 100;
  const w1 = await batch.begin(account, "p:global", { requests: 1 }, 0);
  await batch.finish(w1, { kind: "report", units: {} });
  expect(batch.hasOpen()).toBe(true);
  const reportsBeforeSteady = reports;

  // Simulate steady traffic arriving every 100ms with durable alarm checks at 300ms intervals
  for (let i = 0; i < 10; i++) {
    now += 100;
    const w = await batch.begin(account, "p:global", { requests: 1 }, 0);
    await batch.finish(w, { kind: "report", units: {} });
    // Alarm check during active traffic must NOT flush the open window
    const closed = await batch.flushIfDue();
    expect(closed).toBe(false);
    expect(batch.hasOpen()).toBe(true);
  }
  expect(reports).toBe(reportsBeforeSteady);
  expect(admissions).toBe(2);

  // Advance past idle window -> flushIfDue now closes and settles once
  const dueAt = batch.nextFlushAt()!;
  expect(dueAt).toBeGreaterThan(now);
  now = dueAt;
  const closedAfterIdle = await batch.flushIfDue();
  expect(closedAfterIdle).toBe(true);
  expect(batch.hasOpen()).toBe(false);
  expect(reports).toBe(reportsBeforeSteady + 1);
});

test("LiveUsage native DO RPC (meterRpc & sliceRpc) preserves LiveError status/code, releases deadlines, and falls back to fetch", async () => {
  const { account } = ledger("free", "enforce");
  const makeUsageDo = (idName: string, envRef: { current?: Parameters<typeof meter>[0] }) => {
    const store = new Map<string, unknown>();
    const kv: SyncKvStorage = {
      get: <T>(k: string) => structuredClone(store.get(k)) as T | undefined,
      put: (k, v) => { store.set(k, structuredClone(v)); },
      delete: (k) => store.delete(k),
      list: <T>(opts?: SyncKvListOptions) => [...store]
        .filter(([k]) => k.startsWith(opts?.prefix ?? "") && (!opts?.startAfter || k > opts.startAfter))
        .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
        .slice(0, opts?.limit)
        .map(([k, v]) => [k, structuredClone(v)] as [string, T]),
    };
    const ctx = {
      id: { toString: () => idName, equals: (other: unknown) => String(other) === idName },
      blockConcurrencyWhile: (cb: () => Promise<unknown>) => cb(),
      storage: {
        kv,
        transactionSync: <T>(fn: () => T) => fn(),
        getAlarm: async () => null,
        setAlarm: async () => {},
      },
    } as unknown as DurableObjectState;
    return new LiveUsage(ctx, envRef.current!);
  };

  const envRef: { current?: Parameters<typeof meter>[0] } = {};
  let meterRpcCalls = 0;
  let sliceRpcCalls = 0;
  let fetchCalls = 0;
  const instances = new Map<string, LiveUsage>();
  const getUsage = (name: string) => {
    let inst = instances.get(name);
    if (!inst) {
      inst = makeUsageDo(name, envRef);
      instances.set(name, inst);
    }
    return inst;
  };

  let exposeRpc = true;
  envRef.current = {
    ANDROMEDUS_FREE_DAILY_CENTS: "100",
    LIVE_USAGE: {
      idFromName: (name: string) => name,
      get: (id: unknown) => {
        const inst = getUsage(String(id));
        if (!exposeRpc) {
          return {
            fetch: (url: string, init?: RequestInit) => {
              fetchCalls += 1;
              return inst.fetch(new Request(url, init));
            },
          };
        }
        return {
          fetch: (url: string, init?: RequestInit) => {
            fetchCalls += 1;
            return inst.fetch(new Request(url, init));
          },
          meterRpc: (input: Parameters<LiveUsage["meterRpc"]>[0]) => {
            meterRpcCalls += 1;
            return inst.meterRpc(input);
          },
          sliceRpc: (input: Parameters<LiveUsage["sliceRpc"]>[0]) => {
            sliceRpcCalls += 1;
            return inst.sliceRpc(input);
          },
        };
      },
    },
  } as unknown as Parameters<typeof meter>[0];

  // 1. Free account admission triggers meterRpc -> refill -> sliceRpc with 0 fetch() calls!
  const res = await meter(envRef.current, account, { kind: "admit", units: { requests: 1 } }, "p1:global");
  expect(res).toBeDefined();
  expect(meterRpcCalls).toBe(1);
  expect(sliceRpcCalls).toBe(1);
  expect(fetchCalls).toBe(0);

  // 2. LiveError status & code survive DO RPC serialization (storage_quota_exceeded -> 429)
  try {
    await meter(envRef.current, account, { kind: "reserve", bytes: 1024 ** 4, id: "huge" }, "p1:global");
    expect.unreachable("should throw storage_quota_exceeded");
  } catch (err) {
    expect((err as { code?: string; status?: number }).code).toBe("storage_quota_exceeded");
    expect((err as { code?: string; status?: number }).status).toBe(429);
  }

  // 3. Deadline timer is released cleanly on meterRpc success, error envelope, and transport rejection
  const schedule = globalThis.setTimeout;
  const cancel = globalThis.clearTimeout;
  const outstanding = new Set<unknown>();
  try {
    globalThis.setTimeout = ((cb: () => void, ms: number) => {
      const t = schedule(cb, ms);
      if (ms === 5000) outstanding.add(t);
      return t;
    }) as typeof setTimeout;
    globalThis.clearTimeout = ((t: ReturnType<typeof setTimeout>) => {
      outstanding.delete(t);
      cancel(t);
    }) as typeof clearTimeout;

    for (const mode of ["ok", "err", "throw"] as const) {
      const rpcEnv = {
        LIVE_USAGE: {
          idFromName: () => "x",
          get: () => ({
            meterRpc: async () => {
              expect(outstanding.size).toBe(1);
              if (mode === "throw") throw new Error("rpc transport failed");
              if (mode === "err") return { ok: false, status: 429, code: "limit_exceeded", message: "Quota hit" };
              return { ok: true, value: { ok: true } };
            },
          }),
        },
      } as unknown as Parameters<typeof meter>[0];
      const p = meter(rpcEnv, account, { kind: "summary" });
      if (mode === "ok") await p;
      else await expect(p).rejects.toThrow();
      expect(outstanding.size).toBe(0);
    }
  } finally {
    globalThis.setTimeout = schedule;
    globalThis.clearTimeout = cancel;
  }

  // 4. Fallback to .fetch() works seamlessly when meterRpc / sliceRpc are absent
  exposeRpc = false;
  const fallbackSummary = await meter(envRef.current, account, { kind: "summary" }, "p1:global");
  expect(fallbackSummary).toBeDefined();
  expect(fetchCalls).toBe(1);
});

test("releases remain free across projects, retries, upgrades and monthly rollover", () => {
  const { run, summary, account } = ledger("free", "prepaid");
  run({ kind: "report", units: {}, releases: Array.from({length: 99}, (_, i) => String(i)) });
  account.tier = "payg";
  account.revision++;
  const report = { kind: "report", units: {}, releases: ["a", "b"] } as const;
  for (const source of ["second:a", "second:b"]) run({ ...report, releases: [...report.releases] }, source);
  expect(summary()).toMatchObject({ usedCents: 0, coveredDays: 101, units: { releases: 101 }, availableCents: 500 });
  expect(run({ kind: "projects" }, "control")).toMatchObject({items: [
    { coveredDays: 99, operationCents: 0 }, { coveredDays: 2, operationCents: 0 },
  ]});
  run({ kind: "report", units: {}, releases: ["a"] }, "second:a", start + 30 * day);
  expect(summary(start + 30 * day)).toMatchObject({ coveredDays: 1, usedCents: 0 });
});

test("release volume never consumes credits or prepaid balance, even alongside paid calls", () => {
  for (const tier of ["free", "payg", "pro", "scale"] as const) {
    const { run, summary } = ledger(tier, "prepaid");
    const before = summary();
    const { permit } = run({ kind: "admit", units: { releases: 1_000_000 } }) as AdmissionResult;
    run({ kind: "report", permit, units: { releases: 1_000_000, calls: 40000 } });
    expect(summary()).toMatchObject({
      usedCents: 1, includedUsedCents: 1, availableCents: before.availableCents! - 1,
      spentCents: 0, balanceCents: before.balanceCents,
    });
  }
});

test("release-only reports cannot draw prepaid funds after included credits run out", () => {
  const { run, summary } = ledger("payg", "prepaid");
  run({ kind: "credit", payment: "cs_test_releases", cents: 500 });
  run({ kind: "limit", cents: 100 });
  run({ kind: "report", units: { requests: 10e6 } });
  const { permit } = run({ kind: "admit" }) as AdmissionResult;
  expect(permit?.paid).toBe(true);
  run({ kind: "report", permit, units: { releases: 1000 } });
  expect(summary()).toMatchObject({ usedCents: 500, spentCents: 0, balanceCents: 500 });
});

test("single-project usage returns the exact project and its billing window", () => {
  const { run } = ledger();
  for (const source of ["demo:global", "demo-b:global"]) run({ kind: "report", units: { requests: 100 } }, source);
  const result = run({ kind: "projects", project: "demo" }, "control", start + day);
  expect(result).toMatchObject({ periodStart: start, asOf: start + day, periodEnd: start + 30 * day });
  if (!("items" in result)) throw Error("missing items");
  expect(result.items).toHaveLength(1);
  expect(result.items[0]).toMatchObject({ id: "demo" });
  expect(run({ kind: "projects", project: "absent" }, "control", start + day)).toMatchObject({ items: [] });
});

test("one socket query can resume on its remaining grant after eviction, then settles both reads once", async () => {
  for (const variant of ["resume", "expire", "different", "revision", "write", "disconnect", "crash", "no-room"]) {
    const { kv, account, run, summary } = ledger();
    const source = "first:global";
    let now = start, admissions = 0, reports = 0;
    const create = () => {
      const cp = new ReadCheckpoint(kv);
      const batch = new UsageBatch(async (_, src, op) => {
        admissions++;
        return run(op, src, now) as AdmissionResult;
      }, async (_, src, op, _cold, hasReadRow) => {
        run({...op, sequence: ++reports}, src, now);
        if (op.window && hasReadRow) cp.discard(op.window);
      }, () => {}, () => now, undefined, undefined, {
        park: read => cp.park(read, 100), consume: read => cp.consume(read),
      });
      cp.recover(read => batch.resume(read));
      return batch;
    };
    let batch = create();
    // Connect, then send a query on the newly opened socket.
    const open = await batch.begin(account, source, {requests:1}, 0);
    await batch.finish(open, {kind:"report", units:{}, snapshot:{database:100}});
    const socket = "connection:1";
    const first = await batch.begin(account, source, {messages:1}, 0, socket);
    const result = {kind:"report", units:{calls:1}, releases:[{day:1,id:"v1"}], snapshot:{database:100}} as const;
    await batch.finish(first, {...result, releases:[...result.releases]}, false, socket);
    expect(admissions).toBe(2);
    expect(reports).toBe(1);
    expect(batch.nextFlushAt()).toBe(start+45000);
    now += 31500;
    batch = create();
    if (variant === "disconnect" || variant === "expire") {
      if (variant === "expire") {
        now += 13500;
        expect(await batch.flushIfDue()).toBeTrue();
      } else await batch.closeSocket(socket);
      expect(summary(now).units?.messages).toBe(1);
      expect(batch.hasOpen()).toBeFalse();
      continue;
    }
    const conn = variant === "different" ? "other" : socket;
    const next = await batch.begin(variant === "revision" ? {...account, revision:2} : account,
      source, {messages: variant === "no-room" ? 100000 : 1}, variant === "write" ? 1 : 0, conn);
    if (variant === "crash") {
      expect(create().hasOpen()).toBeFalse();
      const pending = [...kv.list<{op:Operation}>({prefix:"usage:readWindow:"})];
      expect(pending).toHaveLength(1);
      run(pending[0]![1].op, source, now);
      run(pending[0]![1].op, source, now);
      expect(summary(now).units?.messages).toBe(1);
      continue;
    }
    expect(admissions).toBe(variant === "resume" ? 2 : 3);
    await batch.finish(next, {...result, releases:[...result.releases]}, false, conn);
    await batch.flushOpen();
    expect(kv.list({prefix:"readWindow:"})).toHaveLength(0);
    expect(summary(now).units).toMatchObject({calls:2, messages:variant === "no-room" ? 100001 : 2, releases:1});
  }
});

test("warm upgrades and cold socket queries keep one wake read without splitting hot traffic", async () => {
  for (const variant of ["warm", "cold", "burst", "unacknowledged", "wrong-socket"]) {
    const { kv, account, run, summary } = ledger();
    const source = "first:global", socket = "a:v1";
    const result = () => ({ kind: "report" as const, units: { calls: 1 },
      releases: [{ day: 1, id: "v1" }], snapshot: { database: 100 } });
    let now = start, admissions = 0, reports = 0;
    const create = () => {
      const cp = new ReadCheckpoint(kv);
      if (variant !== "unacknowledged") cp.ack(account, source, result());
      const batch = new UsageBatch(async (_, src, op) => {
        admissions++;
        return run(op, src, now) as AdmissionResult;
      }, async (_, src, op, _cold, hasReadRow) => {
        run({ ...op, sequence: ++reports }, src, now);
        if (op.window && hasReadRow) cp.discard(op.window);
      }, () => {}, () => now, (a, s, op) => cp.save(a, s, op, 100),
      (a, s, op) => cp.isAcknowledged(a, s, op), {
        park: read => cp.park(read, 100), consume: read => cp.consume(read),
      });
      cp.recover(read => batch.resume(read));
      return batch;
    };
    let batch = create();
    if (variant !== "cold") {
      // A prior request primes a short shared window for the next upgrade.
      for (let i = 0; i < 2; i++) {
        const open = await batch.begin(account, source, { requests: 1, hubRequests: 1 }, 0);
        await batch.finish(open, { kind: "report", units: {}, snapshot: { database: 100 } });
      }
    }
    const query = async (key = socket) => {
      const call = await batch.begin(account, source, { messages: 1 }, 0, key);
      await batch.finish(call, result(), false, key);
    };
    await query();
    expect(batch.nextFlushAt()).toBe(start + 45_000);
    const before = admissions;
    if (variant === "burst") {
      for (let i = 0; i < 60; i++) {
        now += 50;
        await query();
      }
      expect(batch.nextFlushAt()).toBe(now + 1500);
    } else {
      now += 31500;
      batch = create();
      await query(variant === "wrong-socket" ? "b:v1" : socket);
      if (variant !== "wrong-socket") expect(batch.hasOpen()).toBeFalse();
    }
    await batch.flushOpen();
    expect(admissions - before).toBe(variant === "wrong-socket" ? 1 : 0);
    const count = variant === "burst" ? 61 : 2;
    expect(summary(now).units).toMatchObject({ messages: count, calls: count, releases: 1 });
    if (variant !== "cold") expect(summary(now).units?.requests).toBe(2);
    expect(kv.list({ prefix: "readWindow:" })).toHaveLength(0);
  }
});

test("hot messages enter a reserved window without waiting at 10,000 or double charging", async () => {
  const { account, run, summary } = ledger();
  const jobs: Promise<void>[] = [];
  const admissions: Operation[] = [];
  let reports = 0;
  const batch = new UsageBatch(async (_, src, op) => {
    admissions.push(op);
    return run(op, src) as AdmissionResult;
  }, async (_, src, op) => { run({ ...op, sequence: ++reports }, src); },
  () => {}, () => start, undefined, undefined, undefined, job => jobs.push(job));
  const event = async () => {
    const b = await batch.begin(account, "first:global", { messages: 1 }, 0);
    await batch.finish(b, { kind: "report", units: {} });
  };
  await event(); // Cold start.
  for (let i = 0; i < 9500; i++) await event();
  await Promise.all(jobs);
  expect(jobs.length).toBe(1);
  expect(admissions.length).toBe(3);
  expect(admissions[2]).not.toHaveProperty("units");
  for (let i = 0; i < 501; i++) await event();
  expect(admissions.length).toBe(3);
  await batch.flushOpen();
  expect(reports).toBe(3);
  expect(summary().units?.messages).toBe(10002);
  expect(summary().availableCents).toBeCloseTo(500 - 10002 * 15 / 1e7, 6);
});

test("a speculative hold cannot cross a revision, survive idle, or bypass a denied admission", async () => {
  for (const scenario of ["late", "revision", "idle", "denied", "exact"]) {
    const { account } = ledger();
    let release!: () => void;
    const wait = new Promise<void>(resolve => { release = resolve; });
    const jobs: Promise<void>[] = [];
    let billed = 0, empty = 0, normal = 0;
    const batch = new UsageBatch(async (_, src, op) => {
      if (!op.units) {
        if (scenario === "denied") throw Error("exhausted");
        if (scenario === "exact") return {};
        if (scenario === "late") await wait;
      } else if (++normal > 2) throw Error("exhausted");
      return { grant: 1_000_000 };
    }, async (_, src, op) => {
      billed += op.units.messages ?? 0;
      if (!op.units.messages) empty++;
    }, () => {}, () => start, undefined, undefined, undefined, job => jobs.push(job));
    const begin = (a = account) => batch.begin(a, "first:global", { messages: 1 }, 0);
    const events = scenario === "denied" || scenario === "exact" ? 10001 : 9501;
    for (let i = 0; i < events; i++) await batch.finish(await begin(), { kind: "report", units: {} });
    expect(jobs.length).toBe(1);
    if (scenario === "revision") await expect(begin({ ...account, revision: 2 })).rejects.toThrow("exhausted");
    else if (events === 10001) await expect(begin()).rejects.toThrow("exhausted");
    await batch.flushOpen();
    release();
    await Promise.all(jobs);
    expect(empty).toBe(events === 10001 ? 0 : 1);
    expect(billed).toBe(events);
    expect(batch.hasOpen()).toBeFalse();
  }
});

test("a hot upgrade and three rematches share one bounded grant and settle once even on lost ack", async () => {
  const { run, account, summary, writes } = ledger();
  let now = start;
  const reports: Operation[] = [];
  const batch = new UsageBatch(async (_, src, op) => run(op, src, now) as AdmissionResult,
    async (_, src, op) => {
      const receipt = { ...op, sequence: reports.length + 1 };
      reports.push(receipt);
      run(receipt, src, now);
      run(receipt, src, now);
    }, () => {}, () => now);
  const source = "first:global";
  const warm = await batch.begin(account, source, { requests: 1 }, 0);
  await batch.finish(warm, { kind: "report", units: {} });
  const before = writes();
  const ws = await batch.begin(account, source, { requests: 1 }, 0, undefined, true);
  await batch.finish(ws, { kind: "report", units: {} });
  for (let i = 0; i < 840; i++) {
    if (i % 2 === 0) now += 500;
    const edit = await batch.begin(account, source, { messages: 1 }, 1);
    expect(edit).toBe(ws);
    await batch.finish(edit, { kind: "report", units: { calls: 1 } });
  }
  expect(writes() - before).toBe(1);
  expect(reports).toHaveLength(1);
  now = batch.nextFlushAt()!;
  await batch.flushIfDue();
  expect(writes() - before).toBe(4);
  expect(reports).toHaveLength(2);
  expect(summary(now).units).toMatchObject({ requests: 2, messages: 840, calls: 840 });
});

test("interactive grants expire on crash, cannot cross a reset or skip storage admission", async () => {
  const op = { kind: "admit", interactive: true, window: "game", units: { requests: 1 } } as const;
  const { run, summary } = ledger();
  expect(run(op)).toMatchObject({ extended: true, canGrow: true });
  expect(summary(start + 600_000).availableCents).toBeCloseTo(499.9);
  expect(summary(start + 605_001).availableCents).toBe(500);
  const late = { kind: "report", window: "game", sequence: 12, units: { calls: 20 } } as const;
  run(late, "first:global", start + 606_000);
  run(late, "first:global", start + 607_000);
  expect(summary(start + 608_000).units?.calls).toBe(20);
  expect(ledger().run(op, "first:global", start + day - 300_000)).not.toHaveProperty("extended");
  const full = ledger();
  full.run({ kind: "report", units: {}, snapshot: { database: 2 * 1024 ** 3 } });
  expect(full.run(op)).not.toHaveProperty("canGrow");
  expect(() => full.run({ ...op, window: "write", growth: 1 })).toThrow("storage limit");
});

test("reserved attempt blocks survive a crash, respect the cap and return unused capacity on clean idle", () => {
  const db = new Database(":memory:");
  db.run("CREATE TABLE _live_meta (key TEXT PRIMARY KEY, value TEXT)");
  const sql: LiveSql = { exec: (q: string, ...p: unknown[]) => db.query(q).all(...(p as never[])) as never[] };
  const project = { tier: "free" as const, hub: "global" };
  const used = () => JSON.parse((db.query("SELECT value FROM _live_meta").get() as {value:string}).value).count;
  const first = new BufferedHubBudget(sql);
  for (let i = 0; i < 850; i++) first.charge(project, "attempts", start);
  expect(used()).toBeGreaterThanOrEqual(850);
  expect(db.query("SELECT total_changes() AS n").get()).toEqual({ n: 5 });
  first.flush();
  expect(used()).toBe(850);
  first.charge(project, "attempts", start);
  first.charge(project, "attempts", start);
  const reserved = used();
  expect(reserved).toBeGreaterThan(852);
  const cold = new BufferedHubBudget(sql);
  for (let i = reserved; i < 25_000; i++) cold.charge(project, "attempts", start);
  expect(() => cold.charge(project, "attempts", start)).toThrow("Daily function attempts");
  expect(used()).toBe(25_000);
  cold.charge(project, "attempts", start + day);
  expect(used()).toBe(1);
  cold.charge(project, "attempts", start);
  cold.flush();
  expect(used()).toBe(2);
  db.close();
});

test("an older ledger or a full database requires a fresh admission on the first write", async () => {
  for (const legacy of [true, false]) {
    const { run, account } = ledger();
    if (!legacy) run({ kind: "report", units: {}, snapshot: { database: 2 * 1024 ** 3 } });
    let admissions = 0;
    const batch = new UsageBatch(async (_, src, op) => {
      admissions++;
      return run(legacy ? { ...op, interactive: undefined } : op, src) as AdmissionResult;
    }, async (_, src, op) => { run(op, src); }, () => {}, () => start);
    for (let i = 0; i < 2; i++) {
      const ticket = await batch.begin(account, "first:global", { requests: 1 }, 0, undefined, true);
      await batch.finish(ticket, { kind: "report", units: {} });
    }
    expect(batch.hasOpen()).toBeTrue();
    const attempt = batch.begin(account, "first:global", { messages: 1 }, 1);
    if (legacy) {
      const ticket = await attempt;
      expect(ticket.deadline).toBe(start + 180_000);
      await batch.finish(ticket, { kind: "report", units: {} });
      await batch.flushOpen();
    } else {
      await expect(attempt).rejects.toThrow("storage limit");
    }
    expect(admissions).toBe(3);
  }
});

test("a failed reservation never authorizes the next attempt and an idle flush is retryable", () => {
  let stored = 0, reject = true;
  const sql: LiveSql = {
    exec(query, ...args) {
      if (query.startsWith("INSERT")) {
        if (reject) throw Error("storage unavailable");
        stored = JSON.parse(String(args[1])).count;
      }
      return [];
    },
  };
  const budget = new BufferedHubBudget(sql);
  const charge = () => budget.charge({ tier: "free", hub: "global" }, "attempts", start);
  expect(charge).toThrow("storage unavailable");
  expect(charge).toThrow("storage unavailable");
  reject = false;
  charge();
  expect(stored).toBe(1);
  charge();
  expect(stored).toBeGreaterThan(2);
  reject = true;
  expect(() => budget.flush()).toThrow("storage unavailable");
  reject = false;
  budget.flush();
  expect(stored).toBe(2);
  reject = true;
  budget.flush();
});

test("growth windows reserve real headroom, expire and release without billing unused bytes", () => {
  const { run, summary } = ledger();
  const source = "first:global";
  const other = "other:global";
  const gib = 1024 ** 3;
  const admit = { kind: "admit", growth: 1, window: "batch", bufferGrowth: true } as const;
  run({kind: "report", units: {}, snapshot: {database: 8192}});
  const first = run(admit, source) as AdmissionResult;
  expect(first.database).toEqual({base: 8192, ceiling: 8192 + 256 * 1024});
  expect(summary().databaseBytes).toBe(8192);
  const file = {kind:"reserve", id:"upload", bytes:2 * gib - 8192 - 128 * 1024} as const;
  expect(() => run(file, other)).toThrow("storage limit");
  // Reporting for a different hub cannot release this one.
  run({kind:"report", units:{}, window:"batch"}, other);
  expect(() => run(file, other)).toThrow("storage limit");
  run({kind:"report", units:{}, window:"batch", snapshot:{database:16384}, sequence:1}, source);
  expect(summary().databaseBytes).toBe(16384);
  run(file, other);
  expect((run({...admit, window:"low"}, source) as AdmissionResult).database).toBeUndefined();
  const cold = ledger();
  cold.run(admit);
  const full = { ...file, bytes: 2 * gib };
  expect(() => cold.run(full, other)).toThrow("storage limit");
  cold.run(full, other, start + 185001);
  expect(cold.summary(start + 185001).databaseBytes).toBe(0);
  expect((ledger("free","shadow").run(admit) as AdmissionResult).database).toBeUndefined();
  expect((ledger().run({...admit, bufferGrowth:undefined}) as AdmissionResult).database).toBeUndefined();
});

function growthBurst() {
  const {account, run, summary, kv} = ledger();
  const cp = new ReadCheckpoint(kv);
  let reports = 0, allocations = 0, clock = start, fail = false;
  const batch = new UsageBatch(
    async (_, src, op) => run(op, src, clock) as AdmissionResult,
    async (a, src, report, _cold, checkpoint) => {
      if (checkpoint && report.window) cp.discard(report.window);
      run({...report, sequence:++reports}, src, clock);
      cp.ack(a, src, report);
    },
    () => {}, () => clock, undefined, undefined, undefined, undefined,
    (a, src, report) => {
      if (fail) throw Error("write failed");
      allocations++;
      return cp.saveGrowth(a, src, report);
    },
  );
  async function write(database: number, files?: number) {
    const w = await batch.begin(account, "first:global", {requests:1}, 1);
    await batch.finish(w, {kind:"report", units:{rowsWritten:1}, snapshot:files === undefined ? {database} : {database, files}});
    return w;
  }
  async function hot() {
    await write(4096); // Cold admission.
    await write(4096);
    await write(8192); // First growth report signals a hot writer.
    expect(reports).toBe(2);
    expect((await write(12288)).database?.base).toBe(8192);
    expect(allocations).toBe(1);
  }
  return {
    kv, run, write, hot, batch, account, fail() { fail = true; }, summary: () => summary(clock),
    advance(ms:number) { clock += ms; }, reports: () => reports, allocations: () => allocations,
  };
}

test("concurrent acknowledgments share one growth checkpoint and only charge measured work", async () => {
  const burst = growthBurst();
  await burst.hot();
  const { batch, account } = burst;
  const replies = await Promise.all(Array.from({ length: 32 }, () =>
    batch.begin(account, "first:global", { requests: 1 }, 1)));
  for (const reply of replies) expect(reply).toBe(replies[0]!);
  await batch.finish(replies[0]!, { kind: "report", units: { calls: 1, rowsWritten: 1 }, snapshot: { database: 16384 } });
  expect(burst.allocations()).toBe(2);
  expect(batch.hasOpen()).toBe(true);
  expect(burst.kv.list({prefix:"readWindow:"})).toHaveLength(1);
  for (const reply of replies.slice(1)) {
    await batch.finish(reply, { kind: "report", units: { calls: 1 }, snapshot: { database: 16384 } });
  }
  expect(burst.allocations()).toBe(2);
  expect(burst.reports()).toBe(2);
  await batch.flushOpen();
  expect(burst.reports()).toBe(3);
  expect(burst.summary()).toMatchObject({databaseBytes:16384, units:{requests:36, calls:32, rowsWritten:5}});
  expect(burst.kv.list({prefix:"readWindow:"})).toHaveLength(0);
});

test("a restart between replies recovers all admissions and the one actual write without projecting sibling calls", async () => {
  const burst = growthBurst();
  await burst.hot();
  const { batch, account } = burst;
  const first = await batch.begin(account, "first:global", {requests:1}, 1);
  await batch.begin(account, "first:global", {requests:1}, 1);
  await batch.finish(first, {kind:"report", units:{rowsWritten:1, calls:1}, snapshot:{database:16384}});
  const recover = () => new ReadCheckpoint(burst.kv).recover(undefined, (_, src, op) => {
    expect(op.snapshot?.database).toBe(16384);
    const recovered = {...op, direct:false, sequence:10};
    burst.run(recovered, src);
    burst.run(recovered, src);
  });
  recover();
  recover();
  expect(burst.summary()).toMatchObject({databaseBytes:16384, units:{requests:6, rowsWritten:5, calls:1}});
});

test("hot storage growth coalesces exact counters until idle with no write for a stable gauge", async () => {
  const burst = growthBurst();
  await burst.hot();
  for (let n = 4; n <= 34; n++) {
    await burst.write(n * 4096);
    await burst.write(n * 4096);
  }
  expect(burst.allocations()).toBe(32);
  expect(burst.reports()).toBe(2);
  expect(burst.kv.list({prefix:"readWindow:"})).toHaveLength(1);
  burst.advance(1600);
  expect(await burst.batch.flushIfDue()).toBe(true);
  await burst.batch.flushOpen();
  expect(burst.reports()).toBe(3);
  expect(burst.summary()).toMatchObject({databaseBytes:34 * 4096, units:{requests:66, rowsWritten:66}});
  expect(burst.kv.list({prefix:"readWindow:"})).toHaveLength(0);
});

test("growth, shrink, file writes, checkpoint failure and the hard deadline close the right window", async () => {
  for (const reason of ["cap", "shrink", "file", "error", "deadline"]) {
    const burst = growthBurst();
    await burst.hot();
    if (reason === "error") burst.fail();
    if (reason === "deadline") {
      for (let i=0; i<4; i++) {
        burst.advance(1000);
        await burst.write((4+i) * 4096);
      }
      expect(burst.reports()).toBe(2);
      burst.advance(1000);
      expect(await burst.batch.flushIfDue()).toBe(true);
    } else {
      await burst.write(reason === "cap" ? 300000 : reason === "shrink" ? 4096 : 16384,
        reason === "file" ? 512 : undefined);
    }
    expect(burst.reports()).toBe(3);
    expect(burst.kv.list({prefix:"readWindow:"})).toHaveLength(0);
  }
});

test("restart consumes a growing window once, even when the final acknowledgement is lost", async () => {
  const burst = growthBurst();
  await burst.hot();
  await burst.write(16384);
  const cp = new ReadCheckpoint(burst.kv);
  const recover = () => cp.recover(() => { throw Error("writer cannot resume as a read"); }, (_, src, op) => {
    expect(op.snapshot?.database).toBe(16384);
    // A concurrent removal shrank storage before activation.
    const recovered = {...op, direct:false, sequence:10, snapshot:{database:8192}};
    burst.run(recovered, src);
    burst.run(recovered, src);
  });
  recover();
  recover();
  expect(burst.summary()).toMatchObject({databaseBytes:8192, units:{requests:5, rowsWritten:5}});
  expect(burst.kv.list({prefix:"readWindow:"})).toHaveLength(0);
});
