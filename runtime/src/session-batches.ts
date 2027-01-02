import type { FunctionDatabase } from "./function-db";
import type { FunctionTrace } from "./hosted-functions";
import type { ReadDependency } from "./reactivity";
import type { SessionMemory } from "./session-memory";
import { LiveError, type LiveHubRuntimeContext } from "./types";

const table = "sessionReceipts";
const encoder = new TextEncoder();
type Room = ReturnType<SessionMemory["begin"]>;
type Entry = [string, unknown[]];
type Page = (Entry | null)[];
type Reply = { value: unknown; invalidatedTables: string[]; commitSeq?: number };

type Accounting = {
  revision: number;
  dependencies: ReadDependency[];
  argumentBytes: number;
  trace: FunctionTrace;
  current?: (ctx: LiveHubRuntimeContext) => boolean;
};
type Submission = Accounting & {
  room: Room;
  actor: string;
  until: number;
  waitMs: number;
  value: unknown;
};

type Slot = { slot: number; entry?: Entry; until?: number };
type Waiting = {
  current?: Accounting["current"];
  room?: Room;
  slots: Slot[];
  queuedAt: number;
  waitMs: number;
  trace: FunctionTrace;
  revision: number;
  dependencies: ReadDependency[];
  resolve(reply: Reply): void;
  reject(error: unknown): void;
};

type Group = {
  id: string;
  members: Waiting[];
  count: number;
  bytes: number;
  deadline: number;
  timer?: ReturnType<typeof setTimeout>;
};

type Dependencies = {
  now(): number;
  context(): LiveHubRuntimeContext;
  assertActive(): void;
  stale(revision: number, dependencies: ReadDependency[]): boolean;
  database(): FunctionDatabase;
  commit(db: FunctionDatabase): number;
};

function conflict() {
  return new LiveError("conflict", "Settlement changed or expired. Retry both approvals.");
}

// 256 slots, each at most 240 bytes *including* JSON string escaping, leave
// room for the enclosing document and metadata on a 64 KiB project.
function valid(entry: Entry) {
  return Array.isArray(entry) && entry.length === 2 &&
    typeof entry[0] === "string" && /^[0-9a-f]{64}$/.test(entry[0]) &&
    Array.isArray(entry[1]) && entry[1].length >= 1 && entry[1].length <= 32 &&
    encoder.encode(JSON.stringify(JSON.stringify(entry))).length <= 240;
}

// A hub only coalesces final, replayed receipts. No mutable game state,
// authorization decisions, arbitrary writes or guest code are shared.
export class SessionBatches {
  private groups = new Map<string, Group>();
  private count = 0;
  private bytes = 0;
  private cached?: { id: string; page: Page | null; revision: number };

  constructor(private deps: Dependencies) {}

  clear() {
    this.cached = undefined;
    for (const group of this.groups.values()) {
      this.remove(group);
      for (const member of group.members) member.reject(conflict());
    }
  }

  private read(db: FunctionDatabase, id: string): Page | null {
    const [row] = db.exec({ op: "read", table, where: { _id: id }, limit: 1 }) as { checkpoint: string }[];
    if (!row) return null;
    if (typeof row.checkpoint !== "string" || row.checkpoint.length > 256 * 240)
      throw new LiveError("invalid", "Invalid session checkpoint.");
    const page = JSON.parse(row.checkpoint);
    if (!Array.isArray(page) || page.length > 256 || !page.every(item => item === null || valid(item)))
      throw new LiveError("invalid", "Invalid session checkpoint.");
    return page;
  }

  // Only the projected slot crosses the isolate boundary. Track it separately
  // from guest reads so saving a sibling doesn't replay an expensive match.
  // Explicit application reads of this same row retain ordinary row-level OCC.
  observe(db: FunctionDatabase, revision: number, address: { id: string; slot: number }) {
    if (db.writes.length) throw Error("Batch approval cannot include writes.");
    const { id, slot } = address;
    const lookup = (at: number) => {
      if (this.cached?.revision !== at || this.cached.id !== id) {
        const reader = this.deps.database();
        this.cached = { id, revision: at, page: this.read(reader, id) };
        db.rowsRead += reader.rowsRead;
        db.sqlStatements += reader.sqlStatements;
      }
      return this.cached.page?.[slot] ?? null;
    };
    const value = lookup(revision);
    return {
      table, value,
      changed: (at: number) => at !== revision && JSON.stringify(lookup(at)) !== JSON.stringify(value),
    };
  }

  submit(input: Submission): Promise<Reply> {
    const { room, until, actor, waitMs } = input;
    const pending = room.data && JSON.parse(room.data);
    const value = input.value as { status?: unknown; results?: unknown[] } | null;
    const now = this.deps.now();
    if (!room.batch || !pending || !Number.isSafeInteger(until) || pending.until !== until ||
        until <= now || pending.actor === actor || typeof pending.actor !== "string" ||
        !Number.isInteger(waitMs) || waitMs < 1 || waitMs > 2000 ||
        value?.status !== "committed" || !Array.isArray(value.results))
      throw new LiveError("invalid", "Invalid batch approval.");
    const entry: Entry = [pending.fingerprint, value.results];
    if (!valid(entry)) throw new LiveError("payload_too_large", "Invalid batch result.");
    const { id, slot } = room.batch;
    return this.enqueue(input, id, [{ slot, entry, until }], waitMs, now, room);
  }

  // Only the deployed handler can produce these private projections. The
  // collector receives room IDs and outcomes, never another player's results.
  submitSigned(input: Accounting, group: unknown, submission: Record<string, unknown>,
    deadlines: number[], current: (ctx: LiveHubRuntimeContext) => boolean): Promise<Reply> {
    const { waitMs, slots } = submission;
    const now = this.deps.now();
    if (typeof group !== "string" || !/^[a-zA-Z0-9_-]{1,92}$/.test(group) ||
        typeof waitMs !== "number" || !Number.isInteger(waitMs) || waitMs < 1 || waitMs > 2000 ||
        !Array.isArray(slots) || !slots.length || slots.length > 64 || deadlines.length !== slots.length)
      throw new LiveError("invalid", "Invalid signed session packet.");
    const seen = new Set<number>();
    const clean: Slot[] = slots.map((item, i) => {
      const { slot, entry, until } = item ?? {};
      if (!Number.isInteger(slot) || slot < 0 || slot > 255 || seen.has(slot))
        throw new LiveError("invalid", "Invalid signed session slot.");
      seen.add(slot);
      if (entry === undefined || !valid(entry) || !Number.isSafeInteger(until) ||
          until <= now || until > now + 90_000 || until > deadlines[i]!) return { slot };
      return { slot, entry, until };
    });
    if (!clean.some(s => s.entry)) return Promise.resolve({
      value: { committed: [], rejected: clean.map(s => group + ":" + s.slot) }, invalidatedTables: [],
    });
    return this.enqueue({ ...input, current }, ":" + group, clean, waitMs, now);
  }

  private enqueue(input: Accounting, id: string, slots: Slot[], waitMs: number, now: number, room?: Room) {
    const { revision, dependencies, trace } = input;
    let deadline = now + waitMs;
    for (const s of slots) if (s.until) deadline = Math.min(deadline, s.until - 1);
    let group = this.groups.get(id);
    if (group && group.count + slots.length > 256) {
      this.flush(group);
      group = undefined;
    }
    if (!group) {
      group = { id, deadline, members: [], count: 0, bytes: 0 };
      this.groups.set(id, group);
    }
    const bytes = input.argumentBytes + JSON.stringify(dependencies).length * 2;
    const reply = new Promise<Reply>((resolve, reject) => {
      group.members.push({ room, slots, current: input.current, revision, dependencies, trace, queuedAt: now, waitMs, resolve, reject });
    });
    group.count += slots.length;
    this.count += slots.length;
    this.bytes += bytes;
    group.bytes += bytes;

    // Invocation slots are released before waiting. Bound this separate
    // queue even when clients target many groups or use large proposals.
    if (this.count >= 256 || this.bytes >= 12 * 1024 * 1024 || group.deadline <= now || deadline <= now) {
      this.flush(group);
    } else if (!group.timer || deadline < group.deadline) {
      clearTimeout(group.timer);
      group.deadline = deadline;
      group.timer = setTimeout(() => this.flush(group), deadline - now);
    }
    return reply;
  }

  private remove(group: Group) {
    clearTimeout(group.timer);
    this.groups.delete(group.id);
    this.count -= group.count;
    this.bytes -= group.bytes;
  }

  private flush(group: Group) {
    if (this.groups.get(group.id) !== group) return;
    this.remove(group);
    try {
      this.deps.assertActive();
      const now = this.deps.now();
      // From the final roster/expiry checks through commit there is no
      // await. A single stale vote cannot block the other matches.
      const ready = group.members.filter(m => {
        if ((!m.room || m.room.ready(now)) && (!m.current || m.current(this.deps.context())) &&
            !this.deps.stale(m.revision, m.dependencies)) return true;
        m.reject(conflict());
        return false;
      });
      if (!ready.length) return;
      const db = this.deps.database();
      const stored = this.read(db, group.id);
      const page = stored ?? [];
      const winners: { member: Waiting; value: unknown }[] = [];
      let writer: Waiting | undefined;
      for (const member of ready) {
        const committed: string[] = [], rejected: string[] = [];
        for (const { slot, entry, until } of member.slots) {
          const previous = page[slot];
          if (!entry || !until || until <= now ||
              (previous && JSON.stringify(previous) !== JSON.stringify(entry))) {
            if (member.room) member.reject(conflict());
            else rejected.push(group.id.slice(1) + ":" + slot);
            continue;
          }
          if (!previous) { page[slot] = entry; writer ??= member; }
          if (member.room) winners.push({ member, value: { status: "committed", results: entry[1] } });
          else committed.push(group.id.slice(1) + ":" + slot);
        }
        if (!member.room) winners.push({ member, value: { committed, rejected } });
      }
      if (!winners.length) return;
      let commitSeq: number | undefined;
      if (writer) {
        db.call(JSON.stringify({
          op: stored ? "replace" : "insert", table, id: group.id, value: { checkpoint: JSON.stringify(page) },
        }));
        commitSeq = this.deps.commit(db);
      }
      // Retried packets can be entirely satisfied by an existing checkpoint.
      // Attribute the real database work just once even with many replies.
      const leader = (writer ?? winners[0]!.member).trace;
      leader.rowsRead += db.rowsRead;
      leader.sqlStatements += db.sqlStatements;
      leader.rowsWritten += db.rowsWritten;
      if (writer) leader.writtenTables = [table];
      for (const { member: m, value } of winners) {
        m.trace.batchWaitMs = Math.max(0, Math.min(m.waitMs, now - m.queuedAt));
        m.room?.commit();
        m.resolve({ value, invalidatedTables: writer ? [table] : [], commitSeq });
      }
    } catch (error) {
      const safe = error instanceof LiveError ? error : new LiveError("invalid", "Session checkpoint failed.");
      for (const member of group.members) member.reject(safe);
    }
  }
}
