import { LiveError, type LiveEnv, type LiveErrorCode, type LiveTier } from "./types";
// Account capacity is independent of legacy per-project limits.
const capacity = {
  free: [100, 2], payg: [500, 10], pro: [10_000, 100], scale: [50_000, 1024],
} as const;

// The account is selected only by the trusted config resolver or control plane.
// One SQLite object per account, independent of project and shard lifetime.
export interface UsageAccount {
  owner: string;
  tier: LiveTier;
  revision: number;
  periodStart?: number;
  periodEnd?: number;
  mode: "shadow" | "enforce" | "prepaid";
}

// Integer nanodollars. $1 per million = 1000 nanodollars per unit.
// Active time is elapsed hub execution time, never socket or hibernation time.
export const rates = {
  requests: 500, hubRequests: 250, messages: 15, rowsRead: 2, rowsWritten: 1800,
  activeMs: 3, releases: 0, calls: 250, emails: 1_000_000,
  fileWrites: 7500, fileReads: 600,
};
export type Counters = Partial<Record<keyof typeof rates, number>>;
export type Snapshot = { openedAt?: number; database?: number; files?: number; sockets?: number };
export type Permit = { cycle: number; epoch: number; paid: boolean };
export const GRANT_MS = 180_000;
export const INTERACTIVE_GRANT_MS = 600_000;
const SETTLEMENT_GRACE_MS = 5_000;
export type AdmissionResult = {
  grant?: number; permit?: Permit; canGrow?: boolean; extended?: boolean;
  database?: { base: number; ceiling: number };
};
export type Operation =
  | { kind: "summary" }
  | { kind: "restore" }
  | { kind: "history"; after?: string }
  | { kind: "projects"; after?: string; project?: string }
  | { kind: "project"; project: string; cents: number | null }
  | { kind: "limit"; cents: number }
  | { kind: "credit"; cents: number; payment: string; attempt?: string }
  | { kind: "reverse"; payment: string; cents: number }
  | { kind: "setup"; token: string; cents?: number; maximum?: number }
  | { kind: "enable"; token: string; method: string }
  | { kind: "disable" }
  | { kind: "authorize"; id: string }
  | { kind: "admit"; project?: string; window?: string; connect?: boolean; interactive?: boolean; bufferGrowth?: boolean; growth?: number; units?: Counters }
  | { kind: "sockets"; active: string[]; before: number }
  | { kind: "reserve"; bytes: number; id: string }
  | { kind: "report"; direct?: boolean; permit?: Permit; window?: string; units: Counters; snapshot?: Snapshot; releases?: (string | { day: number; id: string })[]; sequence?: number; settled?: string[] }
  | { kind: "purge"; project: string; deletedAt?: number };
export interface MeterRequest {
  account: UsageAccount;
  op: Operation;
  source?: string;
}
const CENT = 10_000_000;
const allowance = { free: 500, payg: 500, pro: 2500, scale: 9900 };
const empty = () => ({ database: 0, files: 0, sockets: 0 });
type State = ReturnType<typeof empty> & {
  tier: LiveTier; revision: number; at: number; start: number; end: number;
  units: Counters; used: number; includedUsed: number; paid: number; balance: number;
  cap: number; coveredDays?: number; fileStorage?: number; storage: number; fraction: number; storageCollected?: number;
  subscription?: boolean;
  cycle?: number; epoch?: number; liveSince?: number;
  alerted?: number;
  setup?: string;
  method?: string;
  automatic?: string;
  authorized?: string;
  pack?: number; maximum?: number; attempted?: number;
  activeAt?: number; warned?: boolean; paused?: boolean;
  owner?: string; reviewAt?: number;
  pool?: { day: number; left: number; sequence?: number; allocated?: number };
  failed?: boolean;
  windows?: Record<string, { amount: number; until: number }>;
  held?: number;
  holds: Record<string, { bytes: number; until: number }>;
};

const day = 86_400_000;
const packs = [500, 1000, 2500, 5000, 10000];
type Project = ReturnType<typeof empty> & {
  cycle: number; at: number; cost: number; storage: number; units: Counters; coveredDays?: number; cap?: number;
};
function projectAt(saved: Project | undefined, s: State): Project {
  const p = saved ?? { ...empty(), cycle: s.cycle!, at: s.at, cost: 0, coveredDays: 0, storage: 0, units: {} };
  if (p.cycle !== s.cycle)
    Object.assign(p, { cycle: s.cycle, at: Math.max(s.start, Math.min(s.at, s.cycle!)), cost: 0, coveredDays: 0, storage: 0, units: {} });
  p.storage += (p.database * 0.35 + p.files * 0.03) * Math.max(0, s.at - p.at) / (s.end - s.start);
  p.at = s.at;
  return p;
}

// Import capacity from shadow at first live use. Until an idle project has
// a live row, its contribution to the account must also appear in exports.
function fromPreview(gauges: Project, s: State): Project {
  return { ...gauges, cycle: s.cycle!, at: Math.max(s.liveSince!, s.start),
    cost: 0, coveredDays: 0, storage: 0, units: {}, cap: undefined };
}

function month(now: number) {
  const date = new Date(now);
  const year = date.getUTCFullYear(), m = date.getUTCMonth();
  return { start: Date.UTC(year, m), end: Date.UTC(year, m + 1) };
}

function available(s: State, prepaid: boolean) {
  return Math.max(0, Math.max(0, allowance[s.tier] * CENT - s.includedUsed) +
    (prepaid && s.tier !== "free" ? Math.min(Math.max(0, s.balance), Math.max(0, s.cap - s.paid)) : 0) - (s.held ?? 0));
}

function debit(s: State, amount: number, prepaid: boolean) {
  // An operation already in flight may finish over budget. The platform absorbs
  // the excess. Raising the cap or adding funds never bills previous traffic.
  const collectible = Math.min(amount, available(s, prepaid));
  const included = Math.min(collectible, Math.max(0, allowance[s.tier] * CENT - s.includedUsed));
  s.includedUsed += included;
  s.paid += collectible - included;
  s.balance -= collectible - included;
  s.used += amount;
  return collectible;
}

function accrue(s: State, until: number, prepaid: boolean) {
  // Byte-time, not a charge on the ending balance. No per-project timers.
  const nanos = s.fraction + (s.database * 0.35 + s.files * 0.03) * ((until - s.at) / (s.end - s.start));
  const amount = Math.floor(nanos);
  s.fraction = nanos - amount;
  // Older ledgers only have combined storage. Keep that presentation until renewal.
  if (s.fileStorage !== undefined) s.fileStorage += s.files * 0.03 * (until - s.at) / (s.end - s.start);
  s.storage += amount;
  s.storageCollected = (s.storageCollected ?? 0) + debit(s, amount, prepaid);
  s.at = until;
}

// The delete transaction can commit while this object is unreachable. Undo
// byte-time since that commit, including already collected periods. Never
// return more credit than actually collected. A tombstone fences retries.
type Statement = {
  kind: "period"; at: number; end: number; tier?: LiveTier; usedCents: number; spentCents: number;
  storageCents: number; storageCollected?: number; includedUsedCents: number; balanceCents: number;
  lateCents?: number;
};
function reverseDeletedStorage(kv: SyncKvStorage, key: string, s: State, p: Project, deletedAt: number) {
  const rate = p.database * 0.35 + p.files * 0.03;
  if (!rate || deletedAt >= s.at) return;
  const excess = (start: number, end: number, until: number) =>
    Math.ceil(rate * Math.max(0, until - Math.max(deletedAt, start)) / (end - start));
  const stale = Math.min(s.storage, Math.ceil(p.storage), excess(s.start, s.end, s.at));
  const release = Math.min(stale, s.storageCollected ?? 0);
  const refund = Math.min(s.paid, release);
  p.storage = Math.max(0, p.storage - stale);
  s.storage -= stale;
  if (s.fileStorage !== undefined) s.fileStorage = Math.max(0, s.fileStorage - stale * p.files * 0.03 / rate);
  s.used -= stale;
  s.paid -= refund;
  s.balance += refund;
  s.includedUsed -= Math.min(s.includedUsed, release - refund);
  s.storageCollected = (s.storageCollected ?? 0) - release;
  if (deletedAt >= s.start) return;
  const last = kv.get<{ start: number }>(key + ":last");
  for (const [id, bill] of kv.list<Statement>({ prefix: key + ":history:" })) {
    if (bill.kind !== "period" || bill.end <= deletedAt) continue;
    const amount = Math.min(Math.round(bill.storageCents * CENT), excess(bill.at, bill.end, bill.end));
    const collected = Math.min(amount, bill.storageCollected ?? 0);
    const paid = Math.min(collected, Math.round(bill.spentCents * CENT));
    bill.storageCollected = (bill.storageCollected ?? 0) - collected;
    bill.storageCents -= amount / CENT;
    bill.usedCents -= amount / CENT;
    bill.includedUsedCents -= (collected - paid) / CENT;
    bill.spentCents -= paid / CENT;
    bill.balanceCents += paid / CENT;
    s.balance += paid;
    kv.put(id, bill);
    if (bill.at === last?.start)
      kv.put(key + ":last", { start: bill.at, used: bill.usedCents * CENT, paid: bill.spentCents * CENT });
  }
}

export function price(units: Counters) {
  let amount = 0;
  for (const k of Object.keys(units) as (keyof Counters)[]) {
    const count = units[k]!;
    amount += count * rates[k];
    if (!Number.isSafeInteger(count) || count < 0 || !Number.isSafeInteger(amount))
      throw new LiveError("invalid", "Invalid usage measurement.");
  }
  return amount;
}

function record(s: State, units: Counters, prepaid: boolean, project?: Project) {
  const cost = price(units);
  // Keep free usage separate so mixed-rate periods retain the original
  // number of paid days. This counter never determines the price.
  const covered = units.releases ?? 0;
  if (covered) {
    s.coveredDays = (s.coveredDays ?? 0) + covered;
    if (project) project.coveredDays = (project.coveredDays ?? 0) + covered;
  }
  // Completions may cross a project ceiling. Absorb the excess rather than
  // debiting the shared balance or another project's reserved credits.
  const allowed = project?.cap === undefined ? cost : Math.min(cost, Math.max(0, project.cap - project.cost));
  debit(s, allowed, prepaid);
  s.used += cost - allowed;
  if (project) project.cost += cost;
  if (s.pool && s.tier === "free") s.pool.left -= cost;
  for (const k of Object.keys(units) as (keyof Counters)[]) {
    s.units[k] = (s.units[k] ?? 0) + units[k]!;
    if (project) project.units[k] = (project.units[k] ?? 0) + units[k]!;
  }
}

function period(account: UsageAccount, now: number) {
  const { periodStart: start, periodEnd: end } = account;
  return (account.tier === "pro" || account.tier === "scale") && start && end && start <= now && start < end
    ? { start, end, subscription: true } : { ...month(now), subscription: false };
}

function reset(s: State, next: ReturnType<typeof period>) {
  Object.assign(s, next, { windows: {}, held: 0, alerted: 0, automatic: undefined, authorized: undefined, attempted: 0 }, { units: {}, coveredDays: 0, fileStorage: 0, used: 0, storage: 0, storageCollected: 0, paid: 0, includedUsed: 0, fraction: 0 });
  s.at = s.start;
}

// All reads, admission decisions, payment receipts and debits share one
// synchronous transaction. No network operations inside the transaction.
type Job = { intent?: string; owner: string; id: string; threshold: number; start: number; created: number };
function eligible(s: State) {
  const pack = s.pack ?? 500;
  return s.method && s.tier !== "free" && s.cap - s.paid >= pack * CENT &&
    (s.attempted ?? 0) + (s.automatic ? 0 : pack) <= (s.maximum ?? 500) &&
    s.balance >= 0 && s.balance < 100 * CENT && s.includedUsed >= allowance[s.tier] * CENT * 0.8;
}

function disable(s: State) {
  delete s.automatic;
  delete s.authorized;
  delete s.setup;
  delete s.method;
  delete s.failed;
}

// One global object grants small daily slices to individual Free accounts.
// Reuse the latest allocation for a retry even when its response was lost.
class NeedsSlice extends Error {
  constructor(readonly amount: number) { super(); }
}
type Slice = { day: number; amount: number };
type Allocation = Slice & { sequence: number };
type SliceRequest = { holder: string; sequence: number; day: number };
export type SliceRequestInput = SliceRequest & { minimum: number };
export type UsageRpcEnvelope<T = unknown> =
  | { ok: true; value: T }
  | { ok: false; status: number; code: LiveErrorCode; message: string };
const UNSETTLED_RETENTION_MS = 7 * day;
const RELEASE_RETENTION_DAYS = 7;
const LATE_RETENTION_MS = 7 * day;
const PRUNE_SCAN_LIMIT = 512;
type PruneCursor = { phase: "unsettled" | "release" | "late"; after?: string };

function closePeriod(kv: SyncKvStorage, key: string, s: State, receipts: string, now: number, endAt = s.end) {
  kv.put(key + ":history:" + s.cycle + ":period", { kind: "period", at: s.start, end: endAt,
    tier: s.tier, storageCollected: s.storageCollected, usedCents: s.used / CENT, spentCents: s.paid / CENT, storageCents: s.storage / CENT,
    includedUsedCents: s.includedUsed / CENT, balanceCents: s.balance / CENT });
  kv.put(key + ":last", { start: s.start, used: s.used, paid: s.paid });
  // After a long idle period do not collect back charges for skipped months.
  for (const id of Object.keys(s.windows ?? {})) kv.put(receipts + id, { at: now });
}

// Prune expired unsettled receipts, old release-day dedup markers, and closed
// late-settlement keys (folding late amounts into the closed period statement
// first) so KV storage stays flat across months while preserving idempotency
// across recent and active windows.
function pruneExpiredKeys(
  kv: SyncKvStorage,
  key: string,
  now: number,
  activeCycle: number,
  limit = PRUNE_SCAN_LIMIT,
): boolean {
  const pruneKey = key + ":prune";
  const phases: PruneCursor["phase"][] = ["unsettled", "release", "late"];
  const saved = kv.get<PruneCursor>(pruneKey);
  let startIndex = saved ? phases.indexOf(saved.phase) : 0;
  if (startIndex < 0) startIndex = 0;
  let after = saved?.after;
  const cutoffDay = Math.floor(now / day) - RELEASE_RETENTION_DAYS;

  for (let i = startIndex; i < phases.length; i++) {
    const phase = phases[i]!;
    const prefix = key + ":" + phase + ":";
    const rows = [...kv.list({ prefix, limit: limit + 1, ...(after ? { startAfter: after } : {}) })];
    const hasMoreInPhase = rows.length > limit;
    const batch = hasMoreInPhase ? rows.slice(0, limit) : rows;
    for (const [k, value] of batch) {
      if (phase === "unsettled") {
        if (
          value === true ||
          (typeof value === "object" && value !== null &&
            typeof (value as { at?: unknown }).at === "number" &&
            now - (value as { at: number }).at >= UNSETTLED_RETENTION_MS)
        ) {
          kv.delete(k);
        }
      } else if (phase === "release") {
        const rest = k.slice(prefix.length);
        const parts = rest.split(":");
        const releaseDay = Number(parts[1]);
        if (Number.isSafeInteger(releaseDay) && releaseDay < cutoffDay) {
          kv.delete(k);
        }
      } else {
        const cycleStr = k.slice(prefix.length);
        const cycleNum = Number(cycleStr);
        if (cycleNum === activeCycle) continue;
        const histKey = key + ":history:" + cycleStr + ":period";
        const hist = kv.get<Statement>(histKey);
        if (hist) {
          if (hist.end <= now - LATE_RETENTION_MS) {
            const lateNanos = typeof value === "number" && Number.isFinite(value) ? value : 0;
            if (lateNanos > 0) {
              hist.lateCents = (hist.lateCents ?? 0) + lateNanos / CENT;
              kv.put(histKey, hist);
            }
            kv.delete(k);
          }
        } else if (!Number.isFinite(cycleNum) || cycleNum <= now - 45 * day) {
          kv.delete(k);
        }
      }
    }
    if (hasMoreInPhase) {
      kv.put(pruneKey, { phase, after: batch[batch.length - 1]![0] });
      return true;
    }
    after = undefined;
  }
  kv.delete(pruneKey);
  return false;
}

export function allocateSlice(kv: SyncKvStorage, cents: number, minimum: number, now: number, request?: SliceRequest): Slice {
  const today = Math.floor(now / day);
  if (request) {
    if (request.day !== today || !Number.isSafeInteger(request.sequence) || request.sequence < 1)
      throw new LiveError("invalid", "Stale capacity request.");
    const last = kv.get<Allocation>("slice:" + request.holder);
    if (last?.day === today && last.sequence > request.sequence)
      throw new LiveError("invalid", "Superseded capacity request.");
    if (last?.day === today && last.sequence === request.sequence)
      return { day: last.day, amount: last.amount };
  }
  const prior = kv.get<{ day: number; spent: number; ceiling: number }>("free");
  if (prior && prior.day < today) {
    for (const [k, v] of kv.list<Allocation>({ prefix: "slice:", limit: 64 })) {
      if (v && v.day < today) kv.delete(k);
    }
  }
  const pool = prior?.day === today ? prior : { day: today, spent: 0, ceiling: cents * CENT };
  pool.ceiling = Math.min(pool.ceiling, cents * CENT);
  const amount = Math.min(pool.ceiling - pool.spent, Math.max(CENT, minimum));
  if (!Number.isSafeInteger(amount) || amount < minimum || minimum <= 0)
    throw new LiveError("limit_exceeded", "Daily Free capacity reached.", 429);
  pool.spent += amount;
  kv.put("free", pool);
  if (request) kv.put("slice:" + request.holder, { day: today, amount, sequence: request.sequence });
  return { day: today, amount };
}

export function accountOperation(kv: SyncKvStorage, input: MeterRequest, now: number,
  enqueue?: (job: Job) => void, protection?: { daily?: number; idle?: boolean }) {
  const { account, op, source } = input;
  const shadow = account.mode === "shadow";
  const prepaid = account.mode === "prepaid";
  // Cleanup can outlive preview mode. Apply it to the ledger that now
  // owns the shared source gauges, without importing preview spend.
  const cleanup = op.kind === "purge" || op.kind === "sockets" ||
    (op.kind === "report" && op.snapshot?.sockets === 0 && source?.includes(":ws:"));
  const key = shadow && !(cleanup && kv.get("live")) ? "preview" : "live";
  if (op.kind === "purge" && kv.get("deleted:" + op.project)) return { ok: true };
  if (source && kv.get("deleted:" + source.split(":")[0])) {
    if (op.kind === "report" || op.kind === "sockets") return { ok: true };
    throw new LiveError("not_found", "Project deleted.");
  }
  // Seed live gauges from the preview without importing any preview charges.
  // Use the same per-source keys after cutover to avoid doubling idle data.
  const saved = kv.get<State>(key);
  // Revocation is routed to live even in shadow mode. Creating a live
  // ledger here would fence all subsequent preview reports for this owner.
  if (op.kind === "disable" && !saved) return { ok: true };
  const preview = !saved && !shadow ? kv.get<State>("preview") : undefined;
  const s: State = saved ?? {
    holds: {}, ...empty(), ...period(account, now), tier: account.tier, revision: account.revision, at: now,
    units: {}, coveredDays: 0, fileStorage: 0, used: 0, storage: 0, paid: 0, includedUsed: 0, balance: 0, cap: 0, fraction: 0,
  };
  if (preview) {
    s.database = preview.database;
    s.files = preview.files;
    s.sockets = preview.sockets;
  }
  if (key === "preview" && (op.kind === "report" || op.kind === "admit") && kv.get("live")) {
    // A late preview report cannot overwrite live capacity after cutover.
    return { ok: true };
  }
  if (op.kind === "report" && source && !op.direct && op.sequence !== undefined) {
    const sequenceKey = key + ":sequence:" + source;
    if (op.sequence <= (kv.get<number>(sequenceKey) ?? 0)) return { ok: true };
    kv.put(sequenceKey, op.sequence);
  }
  s.owner = account.owner;
  s.liveSince ??= s.at;
  s.activeAt ??= now;
  s.epoch ??= 0;
  s.cycle ??= s.start;
  now = Math.max(now, s.at);
  // A window holds credit without debiting it. Only actual counters are charged.
  // Expiry releases the hold even after an isolate crash.
  s.windows ??= {};
  // Expiry releases money, not the right to report. Only unresolved expired
  // windows need a separate receipt. Consume it in the same transaction as
  // the counters so a lost acknowledgement never bills the same read twice.
  const receipts = key + ":unsettled:";
  const closing = op.kind === "report" && op.window ? source + ":" + op.window : undefined;
  if (closing && !s.windows[closing]) {
    if (kv.get(receipts + closing)) kv.delete(receipts + closing);
    else if (op.kind === "report" && op.direct) return { ok: true };
  }
  s.held = 0;
  for (const [id, hold] of Object.entries(s.windows)) {
    if (id === closing || (op.kind === "purge" && id.startsWith(op.project + ":"))) delete s.windows[id];
    else if (hold.until <= now) {
      kv.put(receipts + id, { at: now });
      delete s.windows[id];
    } else s.held += hold.amount;
  }
  const next = period(account, now);
  const rollback = s.subscription && next.subscription && next.start < s.start;
  const fresh = account.revision >= s.revision && !rollback;
  // Wait for a confirmed new billing period instead of minting another
  // allowance from stale project configuration at renewal.
  const renewed = fresh && next.subscription && next.start >= s.end;
  const calendar = !s.subscription && now >= s.end;
  let rolled = false;
  if (renewed || calendar) {
    accrue(s, s.end, prepaid);
    closePeriod(kv, key, s, receipts, now, s.end);
    reset(s, renewed ? next : { ...month(now), subscription: false });
    s.cycle = s.start;
    s.epoch++;
    pruneExpiredKeys(kv, key, now, s.cycle);
    rolled = true;
  }
  accrue(s, Math.min(now, s.end), prepaid);
  if (fresh && account.revision > s.revision) {
    const prevTier = s.tier;
    const wasSub = !!s.subscription;
    const leavingPaidSub = (prevTier === "pro" || prevTier === "scale") &&
      (account.tier === "free" || account.tier === "payg");
    if (s.tier !== account.tier) s.epoch++;
    if (leavingPaidSub && !rolled) {
      // Ending or downgrading a Pro/Scale subscription closes the paid period
      // cleanly and starts the Free/PAYG calendar period from `now` so stale
      // Pro/Scale `includedUsed` never locks out the downgraded account.
      closePeriod(kv, key, s, receipts, now, Math.min(now, s.end));
      const prevCycle = s.cycle!;
      reset(s, next);
      s.at = now;
      s.cycle = Math.max(s.start, now > prevCycle ? now : prevCycle + 1);
      pruneExpiredKeys(kv, key, now, s.cycle);
    } else if (next.subscription || (wasSub && (account.tier === "free" || account.tier === "payg"))) {
      Object.assign(s, next);
      s.at = Math.min(now, s.end);
    }
    s.tier = account.tier;
    s.revision = account.revision;
    if (s.includedUsed > allowance[s.tier] * CENT) {
      s.includedUsed = allowance[s.tier] * CENT;
    }
    if (s.tier === "free") { s.cap = 0; disable(s); }
    else { s.warned = s.paused = false; s.reviewAt = undefined; }
  }
  const projectId = op.kind === "project" || op.kind === "purge" ? op.project : source?.split(":")[0];
  const projectKey = key + ":project:" + projectId;
  let project: Project | undefined;
  if (projectId && (op.kind === "admit" || op.kind === "report" || op.kind === "sockets" || op.kind === "project" || op.kind === "purge")) {
    const savedProject = kv.get<Project>(projectKey);
    if (savedProject || key === "preview") project = projectAt(savedProject, s);
    else {
      // A cutover can occur during the same cycle. Import gauges only.
      const gauges = kv.get<Project>("preview:project:" + projectId);
      project = projectAt(gauges && fromPreview(gauges, s), s);
    }
  }
  const projectHeld = () => Object.entries(s.windows!).reduce((sum, [id, h]) =>
    sum + (id.startsWith(projectId + ":") ? h.amount : 0), 0);
  const [maxConnections, gib] = capacity[s.tier];
  const maxStorageBytes = gib * 1024 ** 3;
  const update = (id: string, snapshot: Snapshot) => {
    const before = kv.get<ReturnType<typeof empty>>(id) ?? empty();
    const after = { ...before, ...snapshot };
    for (const field of ["sockets", "database", "files"] as const) {
      if (!Number.isSafeInteger(after[field]) || after[field] < 0) throw new LiveError("invalid", "Invalid gauge.");
      s[field] += after[field] - before[field];
      if (project) project[field] = Math.max(0, project[field] + after[field] - before[field]);
    }
    if (!after.sockets && !after.database && !after.files) {
      if (before.sockets || before.database || before.files) kv.delete(id);
    }
    else if (Object.keys(snapshot).some(k => (before as Snapshot)[k as keyof Snapshot] !== after[k as keyof Snapshot])) kv.put(id, after);
  };
  const prefix = "source:";
  let reserved = 0;
  for (const [id, hold] of Object.entries(s.holds)) {
    if (hold.until <= now) delete s.holds[id];
    else reserved += hold.bytes;
  }
  let grant = 0, socketsPending = false, extended = false;
  let database: AdmissionResult["database"];
  const growthHeadroom = maxStorageBytes - s.database - s.files - reserved > 4 * 1024 ** 2;
  if (op.kind === "admit" && !shadow && s.subscription && now >= s.end)
    throw new LiveError("unavailable", "Waiting for subscription renewal.", 503);
  if (!shadow && protection?.idle && s.tier === "free" && s.paused &&
      (op.kind === "admit" || op.kind === "reserve"))
    throw new LiveError("limit_exceeded", "Inactive account. Restore access in Plans & Billing.", 429);
  if (op.kind === "authorize") {
    const method = prepaid && s.automatic === op.id && now < s.end && eligible(s) ? s.method : undefined;
    if (method) s.authorized = op.id;
    kv.put(key, s);
    return { ok: true, method, cents: method ? s.pack ?? 500 : undefined };
  }
  const receipt = (payment: string, cents: number, kind: "payment" | "reversal") =>
    kv.put(key + ":history:" + now + ":" + kind + ":" + payment + ":" + crypto.randomUUID(),
      { kind, at: now, payment, cents, balanceCents: s.balance / CENT });
  if (op.kind === "restore") {
    s.activeAt = now;
    s.paused = s.warned = false;
  } else if (op.kind === "project" && project) {
    if (shadow || (op.cents !== null && (!Number.isInteger(op.cents) || op.cents < 0 || op.cents > 100_000)))
      throw new LiveError("invalid", "Invalid project limit.");
    project.cap = op.cents === null ? undefined : op.cents * CENT;
    s.epoch++;
  } else if (op.kind === "disable") {
    disable(s);
  } else if (op.kind === "setup") {
    const pack = op.cents ?? 500, maximum = op.maximum ?? pack;
    if (!prepaid || s.tier === "free" || !packs.includes(pack) || !Number.isInteger(maximum) ||
        maximum < pack || maximum % pack !== 0 || maximum > 50_000 || s.cap < maximum * CENT || !op.token || s.method)
      throw new LiveError("invalid", "Invalid automatic reload settings.");
    s.pack = pack;
    s.maximum = maximum;
    s.setup = op.token;
  } else if (op.kind === "enable") {
    if (prepaid && s.setup === op.token && op.token && /^pm_[a-zA-Z0-9]+$/.test(op.method)) {
      disable(s);
      s.method = op.method;
    }
  } else if (op.kind === "reverse") {
    if (!Number.isInteger(op.cents) || op.cents < 1 || op.cents > 50_000 || shadow)
      throw new LiveError("invalid", "Invalid reversal.");
    // Stripe reports cumulative refunds. Preserve a reversal even if it
    // arrives before payment confirmation. Spent funds cannot be spent again.
    const prior = kv.get<number>("reversed:" + op.payment) ?? 0;
    if (op.cents > prior) {
      s.epoch++;
      kv.put("reversed:" + op.payment, op.cents);
      if (kv.get("paid:" + op.payment)) s.balance -= (op.cents - prior) * CENT;
      receipt(op.payment, prior - op.cents, "reversal");
      disable(s);
    }
  } else if (op.kind === "credit") {
    // Payment IDs survive month changes, retries, tier changes and project deletion.
    if (!/^(cs|pi)_[a-zA-Z0-9_]{6,256}$/.test(op.payment) || !Number.isInteger(op.cents) ||
        op.cents < 500 || op.cents > 50_000 || shadow) throw new LiveError("invalid", "Invalid payment.");
    const paymentKey = "paid:" + op.payment;
    if (!kv.get(paymentKey)) {
      s.epoch++;
      kv.put(paymentKey, op.cents);
      s.balance += Math.max(0, op.cents - (kv.get<number>("reversed:" + op.payment) ?? 0)) * CENT;
      if (op.attempt && s.automatic === op.attempt) {
        delete s.automatic;
        delete s.authorized;
      }
      receipt(op.payment, op.cents, "payment");
    }
  } else if (op.kind === "limit") {
    if (!prepaid || s.tier === "free" || !Number.isInteger(op.cents) || op.cents < 0 || op.cents > 50_000)
      throw new LiveError("invalid", "Invalid spending limit.");
    if (s.cap !== op.cents * CENT) s.epoch++;
    s.cap = op.cents * CENT;
    if (op.cents < (s.maximum ?? 500)) disable(s);
  } else if (op.kind === "reserve" && source) {
    if (!Number.isSafeInteger(op.bytes) || op.bytes < 0) throw new LiveError("invalid", "Invalid reservation.");
    if (!shadow && (Object.keys(s.holds).length >= 512 ||
        s.database + s.files + reserved + op.bytes > maxStorageBytes)) {
      throw new LiveError("storage_quota_exceeded", "Account storage limit reached.", 429);
    }
    s.holds[source + ":" + op.id] = { bytes: op.bytes, until: now + 300_000 };
  } else if (op.kind === "admit") {
    s.activeAt = now;
    s.warned = s.paused = false;
    const projectLeft = project?.cap === undefined ? Infinity : project.cap - project.cost - projectHeld();
    if (!shadow && (projectLeft <= 0 || projectLeft < price(op.units ?? {})))
      throw new LiveError("limit_exceeded", "Project operation budget exhausted.", 429);
    let remaining = Math.min(available(s, prepaid), projectLeft);
    const baseCost = price(op.units ?? {});
    if (!shadow && (remaining <= 0 || remaining < baseCost))
      throw new LiveError("limit_exceeded", "Account usage credits exhausted. Review Plans & Billing.", 429);
    // Local rejection must never draw from the shared daily pool.
    if (!shadow && op.growth && s.database + s.files + reserved + op.growth > maxStorageBytes)
      throw new LiveError("storage_quota_exceeded", "Account storage limit reached.", 429);
    if (!shadow && op.connect && s.sockets >= maxConnections)
      throw new LiveError("limit_exceeded", "Account connection limit reached.", 429);
    if (!shadow && s.tier === "free" && protection?.daily !== undefined) {
      const today = Math.floor(now / day);
      if (!Number.isSafeInteger(protection.daily) || protection.daily <= 0)
        throw new LiveError("limit_exceeded", "Free traffic temporarily paused.", 429);
      if (s.pool?.day !== today) s.pool = { day: today, left: 0 };
      const minimum = Math.max(1, baseCost) + (s.held ?? 0);
      if (s.pool.left < minimum) {
        // Keep the grant outside the admission transaction. Concurrent work
        // may have filled the last slot while the allocation was in flight.
        const grant = kv.get<Allocation>("allocation");
        if (grant?.day === today && grant.sequence > (s.pool.sequence ?? 0)) {
          s.pool.left += grant.amount - (s.pool.allocated ?? 0);
          s.pool.allocated = grant.amount;
          s.pool.sequence = grant.sequence;
        }
        if (s.pool.left < minimum) throw new NeedsSlice(minimum - s.pool.left);
      }
      remaining = Math.min(remaining, s.pool.left - (s.held ?? 0));
    }
    if (op.connect && source) {
      const id = prefix + source;
      update(id, { sockets: 1, openedAt: now });
    }
    // Reserve at most one tenth of a cent. Near exhaustion use exact admission.
    if (source && op.window && !shadow && s.end - now > GRANT_MS + SETTLEMENT_GRACE_MS &&
        (!op.growth || growthHeadroom) &&
        remaining >= 2_000_000 && price(op.units ?? {}) <= 1_000_000 && Object.keys(s.windows).length < 256) {
      grant = 1_000_000;
      // Amortize admission across rematches. Keep the same monetary cap,
      // leave near-limit accounts alone and never extend across a reset.
      extended = !!op.interactive && growthHeadroom && remaining >= 10 * grant &&
        Math.min(s.end, (Math.floor(now / day) + 1) * day) - now > INTERACTIVE_GRANT_MS + SETTLEMENT_GRACE_MS;
      const until = now + (extended ? INTERACTIVE_GRANT_MS : GRANT_MS) + SETTLEMENT_GRACE_MS;
      s.windows[source + ":" + op.window] = { amount: grant, until };
      s.held += grant;
      // Only hot write windows request room to coalesce small SQLite page
      // allocations. Use the existing expiring storage holds so sibling hubs
      // and file uploads see the reservation. Never bill the reserved bytes.
      if (op.bufferGrowth && op.growth && growthHeadroom && Object.keys(s.holds).length < 256) {
        const base = kv.get<Snapshot>(prefix + source)?.database ?? 0;
        const bytes = 256 * 1024;
        s.holds[source + ":db:" + op.window] = { bytes, until };
        database = { base, ceiling: base + bytes };
      }
    } else if (op.units) record(s, op.units, prepaid, project);

  } else if (op.kind === "sockets" && source) {
    // A delayed snapshot may clear older reservations, never a new accept
    // or a sibling hub. Do not resurrect a socket whose close arrived first.
    const scope = prefix + source + ":";
    const active = new Set(op.active);
    const stale: string[] = [];
    for (const [id, gauge] of kv.list<Snapshot>({ prefix: scope })) {
      if (!gauge.sockets || active.has(id.slice(scope.length))) continue;
      if ((gauge.openedAt ?? 0) < op.before) stale.push(id);
      else socketsPending = true;
    }
    for (const id of stale) update(id, { sockets: 0 });
  } else if (op.kind === "report") {
    if (source && op.window) delete s.holds[source + ":db:" + op.window];
    for (const id of op.settled ?? []) delete s.holds[source + ":" + id];
    if (source && op.snapshot) update(prefix + source, op.snapshot);
    const units = { ...op.units };
    for (const release of op.releases ?? []) {
      const stamp = typeof release === "string" ? Math.floor(now / day) + ":" + release : release.day + ":" + release.id;
      const id = key + ":release:" + projectId + ":" + stamp;
      if (!kv.get(id)) {
        kv.put(id, true);
        units.releases = (units.releases ?? 0) + 1;
      }
    }
    // Never debit the new period or a newly authorized balance for old work.
    // Legacy reports without permits can consume included credits only.
    if (!op.permit || op.permit.cycle === s.cycle)
      record(s, units, prepaid && !!op.permit?.paid && op.permit.epoch === s.epoch, project);
    else {
      const id = key + ":late:" + op.permit.cycle;
      kv.put(id, (kv.get<number>(id) ?? 0) + price(units));
    }
  } else if (op.kind === "purge") {
    if (project && op.deletedAt !== undefined && Number.isSafeInteger(op.deletedAt))
      reverseDeletedStorage(kv, key, s, project, op.deletedAt);
    for (const [id] of [...kv.list({ prefix: prefix + op.project + ":" })]) update(id, empty());
    for (const prefix of [receipts + op.project + ":", key + ":release:" + op.project + ":"])
      for (const [id] of [...kv.list({ prefix })]) kv.delete(id);
    for (const [id] of [...kv.list({ prefix: key + ":sequence:" + op.project + ":" })]) kv.delete(id);
    for (const id of Object.keys(s.holds)) if (id.startsWith(op.project + ":")) delete s.holds[id];
    kv.put("deleted:" + op.project, true);
  }
  if (project && (op.kind !== "admit" || op.connect || (op.units && !grant))) kv.put(projectKey, project);
  const percent = 100 * s.includedUsed / (allowance[s.tier] * CENT);
  const threshold = percent >= 100 ? 100 : percent >= 80 ? 80 : percent >= 50 ? 50 : 0;
  if (enqueue && !shadow && now < s.end) {
    const job = (threshold: number) => ({ owner: account.owner, start: s.start, created: now,
      threshold, id: crypto.randomUUID() });
    if (protection?.idle && s.tier === "free" && s.database + s.files > 0) {
      if (!s.warned && now >= s.activeAt + 60 * day) {
        s.warned = true;
        enqueue(job(-1));
      }
      if (s.warned && !s.paused && now >= s.activeAt + 90 * day) {
        s.paused = true;
        enqueue(job(-2));
      }
      // Leave earlier alarms in place on ordinary traffic. Re-evaluate on wake.
      if (!s.reviewAt || s.reviewAt <= now)
        s.reviewAt = s.paused ? undefined : s.activeAt + (s.warned ? 90 : 60) * day;
    } else {
      s.reviewAt = undefined;
      s.paused = s.warned = false;
    }
    if (threshold > (s.alerted ?? 0)) {
      s.alerted = threshold;
      enqueue(job(threshold));
    }
    // Count attempts at enqueue, including uncertain and declined payments.
    // Disabling and setting up another card cannot restore this budget.
    if (prepaid && !s.automatic && eligible(s)) {
      const reload = job(0);
      s.automatic = reload.id;
      s.attempted = (s.attempted ?? 0) + (s.pack ?? 500);
      enqueue(reload);
    }
  }
  kv.put(key, s);
  if (op.kind === "sockets") return { ok: true, socketsPending };
  // Let an idle hub skip reconciliation only when the ledger is also empty.
  // Other hubs can keep this positive. The repair itself stays hub-scoped.
  if (op.kind === "report" && op.snapshot?.sockets === 0 && project)
    return { ok: true, grant, socketsPending: project.sockets > 0 };
  if (op.kind === "history" || op.kind === "projects") {
    const prefix = key + (op.kind === "projects" ? ":project:" : ":history:");
    const selected = op.kind === "projects" ? op.project : undefined;
    const page = (prefix: string) => {
      if (selected !== undefined) {
        const id = prefix + selected;
        const value = kv.get<Project>(id);
        return value ? [[id, value] as const] : [];
      }
      return kv.list({ prefix, limit: 101, ...(op.after && { startAfter: prefix + op.after }) });
    };
    let rows = [...page(prefix)];
    if (op.kind === "projects" && key === "live") {
      // Use the same project cursor in both sorted lists. Live wins ties,
      // including purged projects whose old gauges must never reappear.
      const merged = new Map(rows);
      const previewPrefix = "preview:project:";
      for (const [id, value] of page(previewPrefix)) {
        const liveKey = prefix + id.slice(previewPrefix.length);
        if (!merged.has(liveKey)) merged.set(liveKey, fromPreview(value as Project, s));
      }
      rows = [...merged].sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0);
    }
    const items = rows.slice(0, 100).map(([id, value]) => {
      const name = id.slice(prefix.length);
      if (op.kind === "history") {
        const entry = value as Record<string, unknown> & { lateCents?: number };
        const pendingLate = (kv.get<number>(key + ":late:" + name.split(":")[0]) ?? 0) / CENT;
        return { ...entry, lateCents: (entry.lateCents ?? 0) + pendingLate };
      }
      const p = projectAt(value as Project, s);
      return { id: name, units: p.units, coveredDays: p.coveredDays ?? 0, operationCents: p.cost / CENT, storageCents: p.storage / CENT,
        connections: p.sockets, databaseBytes: p.database, fileBytes: p.files, deleted: !!kv.get("deleted:" + name),
        limitCents: p.cap === undefined ? null : p.cap / CENT };
    });
    return { ok: true, items, ...(selected !== undefined && { periodStart: s.start, periodEnd: s.end, asOf: s.at }), after: rows.length > 100 ? rows[99]![0].slice(prefix.length) : undefined };
  }
  if (op.kind !== "summary" && op.kind !== "limit" && op.kind !== "restore" && op.kind !== "project") return { ok: true, grant,
    // An upgrade can borrow a write-capable grant without making a
    // read-only connection depend on storage headroom.
    ...(grant && growthHeadroom && op.kind === "admit" && op.interactive && { canGrow: true }),
    ...(extended && { extended: true }),
    ...(database && { database }),
    permit: op.kind === "admit" ? { cycle: s.cycle, epoch: s.epoch,
      paid: prepaid && s.tier !== "free" && s.cap > s.paid && s.balance > 0 } : undefined };
  const last = kv.get<Pick<State, "start" | "used" | "paid">>(key + ":last");
  return {
    periodStart: s.start, asOf: s.at, paused: !!s.paused, inactiveSince: s.activeAt,
    packCents: s.pack ?? 500, maximumCents: s.maximum ?? 500, attemptedCents: s.attempted ?? 0,
    previous: last && { start: last.start, usedCents: last.used / CENT, spentCents: last.paid / CENT },
    automatic: !!s.method, setupPending: !!s.setup, reloadFailed: !!s.failed, threshold,
    mode: account.mode, tier: s.tier, periodEnd: s.end, includedCents: allowance[s.tier],
    usedCents: s.used / CENT, availableCents: available(s, prepaid) / CENT,
    includedUsedCents: s.includedUsed / CENT, spentCents: s.paid / CENT,
    balanceCents: s.balance / CENT, limitCents: s.cap / CENT, storageCents: s.storage / CENT,
    coveredDays: s.coveredDays ?? 0,
    fileStorageCents: s.fileStorage === undefined ? undefined : Math.min(s.storage, Math.round(s.fileStorage)) / CENT,
    units: s.units, databaseBytes: s.database, fileBytes: s.files, connections: s.sockets,
  };
}

export class LiveUsage {
  constructor(private ctx: DurableObjectState, private env: LiveEnv) {
    this.ctx.blockConcurrencyWhile(async () => {
      this.reviewAt = ctx.storage.kv.get<State>("live")?.reviewAt;
      const due = [...ctx.storage.kv.list({ prefix: "job:", limit: 1 })].length ? Date.now() + 1000 : this.reviewAt;
      if (due) await this.wake(due);
    });
  }

  private reviewAt?: number;
  private allocating?: Promise<void>;

  private async refill(ns: DurableObjectNamespace, minimum: number) {
    if (this.allocating) return this.allocating;
    const { kv } = this.ctx.storage;
    const today = Math.floor(Date.now() / day);
    const previous = kv.get<Allocation>("allocation");
    const sequence = previous?.day === today ? previous.sequence + 1 : 1;
    const request: SliceRequest = { holder: this.ctx.id.toString(), day: today, sequence };
    this.allocating = (async () => {
      const stub = ns.get(ns.idFromName("platform:free")) as DurableObjectStub & {
        sliceRpc?: (input: SliceRequestInput) => Promise<UsageRpcEnvelope<Slice>>;
      };
      let slice: Slice;
      if (typeof stub.sliceRpc === "function") {
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
          const timeout = new Promise<never>((_, reject) => {
            timer = setTimeout(() => reject(new LiveError("unavailable", "Daily Free capacity unavailable.", 503)), 3000);
          });
          const envelope = await Promise.race([stub.sliceRpc({ minimum, ...request }), timeout]);
          if (!envelope.ok) {
            throw new LiveError("limit_exceeded", "Daily Free capacity reached.", envelope.status);
          }
          slice = envelope.value;
        } finally {
          clearTimeout(timer);
        }
      } else {
        const response = await stub.fetch("https://usage.internal/slice", {
          method: "POST", body: JSON.stringify({ minimum, ...request }), signal: AbortSignal.timeout(3000),
        });
        if (!response.ok) throw new LiveError("limit_exceeded", "Daily Free capacity reached.", response.status);
        slice = await response.json<Slice>();
      }
      if (slice.day === today) kv.put("allocation", { ...slice, sequence,
        amount: slice.amount + (previous?.day === today ? previous.amount : 0) });
    })();
    try { await this.allocating; }
    finally { this.allocating = undefined; }
  }

  private async wake(due: number) {
    const current = await this.ctx.storage.getAlarm();
    if (current === null || due < current) await this.ctx.storage.setAlarm(due);
  }

  async alarm() {
    const { storage } = this.ctx;
    let pruneMore = false;
    for (const ledgerKey of ["live", "preview"] as const) {
      if (storage.kv.get(ledgerKey + ":prune")) {
        const activeCycle = storage.kv.get<State>(ledgerKey)?.cycle ?? 0;
        if (storage.transactionSync(() => pruneExpiredKeys(storage.kv, ledgerKey, Date.now(), activeCycle))) {
          pruneMore = true;
        }
      }
    }
    const base = this.env.DURANGO_CONTROL_PLANE_URL?.replace(/\/+$/, "");
    const secret = this.env.DURANGO_LIVE_CONTROL_SECRET?.trim();
    if (!base || !secret) {
      if (pruneMore) await this.wake(Date.now() + 60_000);
      return;
    }
    const saved = storage.kv.get<State>("live");
    if (saved?.owner && saved.tier === "free" && saved.reviewAt && saved.reviewAt <= Date.now()) {
      storage.transactionSync(() => accountOperation(storage.kv, {
        account: { owner: saved.owner!, tier: "free", mode: "enforce", revision: saved.revision },
        op: { kind: "summary" },
      }, Date.now(), job => storage.kv.put("job:" + job.id, job), { idle: this.env.ANDROMEDUS_IDLE_PAUSE === "1" }));
      this.reviewAt = storage.kv.get<State>("live")?.reviewAt;
    }
    const jobs = [...storage.kv.list<Job>({ prefix: "job:", limit: 10 })];
    let retry = false;
    for (const [key, job] of jobs) {
      // Never submit a charge outside Stripe's idempotency retention window.
      const expired = Date.now() - job.created >= 20 * 3600_000;
      let failed = expired, skipped = false;
      if (!expired) {
        try {
          const res = await fetch(base + "/api/live/internal/usage", {
            method: "POST", headers: { authorization: "Bearer " + secret, "content-type": "application/json" },
            body: JSON.stringify(job), redirect: "manual", signal: AbortSignal.timeout(15000),
          });
          if (!res.ok) throw new Error("Delivery unavailable");
          const result = await res.json<{ failed?: boolean; skipped?: boolean; pending?: string }>();
          if (result.pending) {
            // Poll the already created intent. Never create a second payment
            // when Stripe has accepted the first one for processing.
            storage.kv.put(key, { ...job, intent: result.pending });
            retry = true;
            continue;
          }
          failed = result.failed === true;
          skipped = result.skipped === true;
        } catch {
          retry = true;
          continue;
        }
      }
      storage.transactionSync(() => {
        const state = storage.kv.get<State>("live");
        if ((skipped || failed) && state?.automatic === job.id) {
          if (skipped && state.authorized !== job.id && !job.intent) {
            // A manual purchase can make a queued reload unnecessary. No
            // request reached the card, so return its reserved cycle budget.
            state.attempted = Math.max(0, (state.attempted ?? 0) - (state.pack ?? 500));
            delete state.automatic;
          } else {
            // Declines and ambiguous submissions keep their attempt budget.
            disable(state);
            state.failed = true;
          }
          storage.kv.put("live", state);
        }
        storage.kv.delete(key);
      });
    }
    if (retry || jobs.length === 10 || pruneMore) await this.wake(Date.now() + (pruneMore && !retry && jobs.length < 10 ? 60_000 : 5 * 60_000));
    if (this.reviewAt) await this.wake(this.reviewAt);
  }

  private sliceCore(allocation: SliceRequestInput): Slice {
    const { storage } = this.ctx;
    const ns = this.env.LIVE_USAGE;
    const configured = this.env.ANDROMEDUS_FREE_DAILY_CENTS;
    const daily = configured === undefined ? undefined : Number(configured);
    if (!ns || !this.ctx.id.equals(ns.idFromName("platform:free")) || !Number.isSafeInteger(daily) || !daily) {
      throw new LiveError("unavailable", "Free capacity unavailable.", 503);
    }
    return storage.transactionSync(() =>
      allocateSlice(storage.kv, daily, allocation.minimum, Date.now(), allocation));
  }

  private async meterCore(input: MeterRequest): Promise<unknown> {
    const { storage } = this.ctx;
    let scheduled = false;
    const enqueue = (job: Job) => {
      storage.kv.put("job:" + job.id, job);
      scheduled = true;
    };
    const ns = this.env.LIVE_USAGE;
    const configured = this.env.ANDROMEDUS_FREE_DAILY_CENTS;
    const daily = configured === undefined ? undefined : Number(configured);
    const apply = () => storage.transactionSync(() => accountOperation(storage.kv, input, Date.now(),
      this.env.DURANGO_CONTROL_PLANE_URL && this.env.DURANGO_LIVE_CONTROL_SECRET ? enqueue : undefined,
      { daily, idle: this.env.ANDROMEDUS_IDLE_PAUSE === "1" }));
    let value;
    for (let tries = 0; ; tries++) {
      try { value = apply(); break; }
      catch (error) {
        if (!(error instanceof NeedsSlice) || !ns) throw error;
        if (tries >= 3) throw new LiveError("unavailable", "Retry capacity check.", 503);
        await this.refill(ns, error.amount);
      }
    }
    if (this.env.ANDROMEDUS_IDLE_PAUSE === "1") {
      const reviewAt = storage.kv.get<State>("live")?.reviewAt;
      if (reviewAt && reviewAt !== this.reviewAt && !scheduled) await this.wake(reviewAt);
      this.reviewAt = reviewAt;
    }
    if (scheduled || storage.kv.get("live:prune") || storage.kv.get("preview:prune")) await this.wake(Date.now() + 1000);
    return value;
  }

  /** Native DO RPC entrypoint for account metering (preserves LiveError status & code). */
  async meterRpc(input: MeterRequest): Promise<UsageRpcEnvelope> {
    try {
      const value = await this.meterCore(input);
      return { ok: true, value };
    } catch (err) {
      if (err instanceof LiveError) {
        return { ok: false, status: err.status, code: err.code, message: err.message };
      }
      throw err;
    }
  }

  /** Native DO RPC entrypoint for Free daily slice allocation. */
  async sliceRpc(input: SliceRequestInput): Promise<UsageRpcEnvelope<Slice>> {
    try {
      const value = this.sliceCore(input);
      return { ok: true, value };
    } catch (err) {
      if (err instanceof LiveError) {
        return { ok: false, status: err.status, code: err.code, message: err.message };
      }
      throw err;
    }
  }

  async fetch(request: Request) {
    const input = await request.json<MeterRequest>();
    try {
      if (new URL(request.url).pathname === "/slice") {
        return Response.json(this.sliceCore(input as unknown as SliceRequestInput));
      }
      return Response.json(await this.meterCore(input));
    } catch (err) {
      if (err instanceof LiveError) return Response.json({ error: err.code, message: err.message }, { status: err.status });
      throw err;
    }
  }
}

export async function meter(env: LiveEnv, account: UsageAccount | undefined, op: Operation, source?: string) {
  if (!account) return;
  // AbortSignal.timeout leaves a timer behind even on fast successful RPCs.
  // The hub shares a finite timer budget across admissions and guest calls.
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const ns = env.LIVE_USAGE;
    if (!ns) throw new Error("Missing usage binding");
    const stub = ns.get(ns.idFromName("account:" + account.owner)) as DurableObjectStub & {
      meterRpc?: (input: MeterRequest) => Promise<UsageRpcEnvelope<AdmissionResult & { message?: string; socketsPending?: boolean }>>;
    };
    if (typeof stub.meterRpc === "function") {
      const timeout = new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new LiveError("unavailable", "Account usage unavailable.", 503)), 5000);
      });
      const envelope = await Promise.race([stub.meterRpc({ account, op, source }), timeout]);
      if (!envelope.ok) {
        throw new LiveError(
          envelope.code || (envelope.status === 429 ? "limit_exceeded" : "unavailable"),
          envelope.message ?? "Usage unavailable.",
          envelope.status,
        );
      }
      return envelope.value;
    }
    timer = setTimeout(() => controller.abort(), 5000);
    const response = await stub.fetch("https://usage.internal/", {
      method: "POST", body: JSON.stringify({ account, op, source }), signal: controller.signal,
    });
    const body = await response.json<AdmissionResult & { message?: string; socketsPending?: boolean }>();
    if (!response.ok) throw new LiveError(response.status === 429 ? "limit_exceeded" : "unavailable",
      body.message ?? "Usage unavailable.", response.status);
    return body;
  } catch (error) {
    if (account.mode === "shadow" && op.kind !== "summary" && op.kind !== "purge" && op.kind !== "sockets") {
      console.warn("Account usage preview unavailable");
      return;
    }
    if (error instanceof LiveError) throw error;
    throw new LiveError("unavailable", "Account usage unavailable.", 503);
  } finally {
    clearTimeout(timer);
  }
}
