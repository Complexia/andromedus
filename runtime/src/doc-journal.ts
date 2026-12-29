import { applyDocOps, type DocObject, type DocOp, type DocSeen, type DocSnapshot, type DocStore, type DocWrite, type StoredDoc } from "./doc-engine";

// Storage for a space of live documents.
//
// Ordinary commits share one row, even with many writers. Older client
// receipts move to an index when a snapshot is taken. Journal rows form a
// ring that is reused in place. A document is copied to its own row when
// the ring is about to overwrite its oldest change, when its last connection
// closes, or when so much changed that the journal would not be smaller.

type Entry = { v: number; s: DocSeen; o: DocOp[] };
export interface JournalSql {
  exec<T extends Record<string, unknown>>(query: string, ...params: unknown[]): T[];
  transaction<T>(run: () => T): T;
}
export interface DocListing { id: string; version: number; bytes: number; updatedAt: number }

export const JOURNAL_SLOTS = 300;
const DIRECT_BYTES = 64 * 1024;

export class DocJournal implements DocStore {
  private sequence = 0;
  private ready = false;
  /** Slot to what it holds. */
  private ring = new Map<number, { sequence: number; ids: Set<string> }>();
  /** Oldest journal entry each document still needs, oldest first. */
  private tail = new Map<string, number>();
  /** Documents known to have their own row. */
  private rows = new Set<string>();

  constructor(private sql: JournalSql, private slots = JOURNAL_SLOTS, private now: () => number = Date.now) {
    // Looking at a space that was never written must not create storage.
    this.ready = sql.exec("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'docs'").length > 0;
    if (!this.ready) return;
    this.createReceipts();
    this.sequence = Number(sql.exec<{ n: number | null }>("SELECT max(sequence) AS n FROM docs_journal")[0]?.n ?? 0);
    const entries = sql.exec<{ slot: number; sequence: number; ids: string }>("SELECT slot, sequence, ids FROM docs_journal ORDER BY sequence");
    const stored = new Map<string, number>();
    for (const { slot, sequence, ids } of entries) {
      const names = new Set(JSON.parse(ids) as string[]);
      this.ring.set(slot, { sequence, ids: names });
      for (const id of names) {
        if (this.tail.has(id)) continue;
        if (!stored.has(id)) stored.set(id, sql.exec<{ sequence: number }>("SELECT sequence FROM docs WHERE id = ?", id)[0]?.sequence ?? 0);
        if (sequence > stored.get(id)!) this.tail.set(id, sequence);
      }
    }
  }

  private createReceipts() {
    this.sql.exec(`CREATE TABLE IF NOT EXISTS docs_receipts (id TEXT NOT NULL, client TEXT NOT NULL,
      n INTEGER NOT NULL, PRIMARY KEY(id, client)) WITHOUT ROWID`);
  }

  readonly receipts = {
    get: (id: string, key: string) => !this.ready ? undefined : this.sql.exec<{ n: number }>(
      "SELECT n FROM docs_receipts WHERE id = ? AND client = ?", id, JSON.stringify(key))[0]?.n,
    put: (id: string, key: string, n: number) => {
      this.sql.exec("INSERT OR REPLACE INTO docs_receipts (id, client, n) VALUES (?, ?, ?)", id, JSON.stringify(key), n);
    },
  };

  private create() {
    if (this.ready) return;
    this.createReceipts();
    this.sql.exec("CREATE TABLE IF NOT EXISTS docs_journal (slot INTEGER PRIMARY KEY, sequence INTEGER NOT NULL, ids TEXT NOT NULL, body TEXT NOT NULL)");
    // Without a separate index, saving a document writes a single row.
    this.sql.exec(`CREATE TABLE IF NOT EXISTS docs (id TEXT PRIMARY KEY, sequence INTEGER NOT NULL, version INTEGER NOT NULL,
      bytes INTEGER NOT NULL, updated INTEGER NOT NULL, seen TEXT NOT NULL, body TEXT NOT NULL) WITHOUT ROWID`);
  }

  load(id: string): StoredDoc | null {
    if (!this.ready) return null;
    const row = this.sql.exec<{ sequence: number; version: number; seen: string; body: string }>(
      "SELECT sequence, version, seen, body FROM docs WHERE id = ?", id)[0];
    if (row) {
      this.rows.add(id);
      // After a restart the ring can end before this row was written. Later
      // entries must still count as newer than it.
      this.sequence = Math.max(this.sequence, row.sequence);
    }
    const first = this.tail.get(id);
    if (!row && first === undefined) return null;
    let data = row ? JSON.parse(row.body) as DocObject : {};
    let version = row?.version ?? 0;
    const seen = new Map(row ? JSON.parse(row.seen) as DocSeen : []);
    if (first !== undefined) {
      const slots = [...this.ring].filter(([, entry]) => entry.sequence >= first && entry.ids.has(id))
        .sort(([, a], [, b]) => a.sequence - b.sequence);
      const owned = new WeakSet<object>();
      for (const [slot] of slots) {
        const { body } = this.sql.exec<{ body: string }>("SELECT body FROM docs_journal WHERE slot = ?", slot)[0]!;
        const entry = (JSON.parse(body) as Record<string, Entry>)[id]!;
        data = applyDocOps(data, entry.o, owned);
        version = entry.v;
        for (const [key, n] of entry.s) { seen.delete(key); seen.set(key, n); }
      }
    }
    return { data, version, seen: [...seen] };
  }

  commit(writes: DocWrite[], current: (id: string) => DocSnapshot) {
    const sequence = this.sequence + 1, slot = sequence % this.slots;
    const entries: Record<string, Entry> = {}, snapshots = new Map<string, () => DocSnapshot>();
    for (const write of writes) {
      // New documents get a row at once, so listings only read one table.
      if (write.compact || !this.rows.has(write.id) || write.bytes > DIRECT_BYTES) snapshots.set(write.id, write.snapshot);
      else entries[write.id] = { v: write.version, s: write.seen(), o: write.ops() };
    }
    let journaled = Object.keys(entries).length > 0;
    if (journaled) {
      const overwritten = this.ring.get(slot)?.sequence ?? 0;
      // Spread copies out instead of making them all when the ring wraps.
      let early = Math.ceil(this.tail.size / (this.slots / 2));
      for (const [id, first] of this.tail) {
        const due = first <= overwritten;
        if (!due && (early <= 0 || first > sequence - this.slots / 2)) break;
        early--;
        if (snapshots.has(id)) continue;
        snapshots.set(id, () => current(id));
        delete entries[id];
      }
      journaled = Object.keys(entries).length > 0;
    }
    const ids = Object.keys(entries);
    this.sql.transaction(() => {
      this.create();
      // First, because a document that is not loaded is read from the ring.
      for (const [id, snapshot] of snapshots) this.write(id, sequence, snapshot());
      if (journaled) this.sql.exec("INSERT OR REPLACE INTO docs_journal (slot, sequence, ids, body) VALUES (?, ?, ?, ?)",
        slot, sequence, JSON.stringify(ids), JSON.stringify(entries));
    });
    // Only after the transaction, so a failure leaves this in step with it.
    this.ready = true;
    this.sequence = sequence;
    for (const id of snapshots.keys()) { this.rows.add(id); this.tail.delete(id); }
    if (!journaled) return;
    this.ring.set(slot, { sequence, ids: new Set(ids) });
    for (const id of ids) if (!this.tail.has(id)) this.tail.set(id, sequence);
  }

  private write(id: string, sequence: number, { json, bytes, version, seen }: DocSnapshot) {
    this.sql.exec("INSERT OR REPLACE INTO docs (id, sequence, version, bytes, updated, seen, body) VALUES (?, ?, ?, ?, ?, ?, ?)",
      id, sequence, version, bytes, this.now(), JSON.stringify(seen), json);
  }

  release(id: string, current: (id: string) => DocSnapshot) {
    if (this.tail.has(id)) {
      this.write(id, this.sequence, current(id));
      this.tail.delete(id);
    }
    this.rows.delete(id);
  }

  remove(id: string) {
    this.tail.delete(id);
    this.rows.delete(id);
    if (!this.ready) return;
    this.sql.transaction(() => {
      this.sql.exec("DELETE FROM docs WHERE id = ?", id);
      this.sql.exec("DELETE FROM docs_receipts WHERE id = ?", id);
      // Nothing of a deleted document stays behind in the ring.
      for (const [slot, entry] of this.ring) {
        if (!entry.ids.has(id)) continue;
        const { body } = this.sql.exec<{ body: string }>("SELECT body FROM docs_journal WHERE slot = ?", slot)[0]!;
        const rest = JSON.parse(body) as Record<string, Entry>;
        delete rest[id];
        this.sql.exec("UPDATE docs_journal SET ids = ?, body = ? WHERE slot = ?", JSON.stringify(Object.keys(rest)), JSON.stringify(rest), slot);
      }
    });
    for (const entry of this.ring.values()) entry.ids.delete(id);
  }

  list(prefix: string, after: string | undefined, limit: number): DocListing[] {
    if (!this.ready) return [];
    return this.sql.exec<{ id: string; version: number; bytes: number; updated: number }>(
      "SELECT id, version, bytes, updated FROM docs WHERE id >= ? AND id > ? AND id < ? ORDER BY id LIMIT ?",
      prefix, after ?? "", prefix + "\u{10ffff}", limit,
    ).map(({ updated, ...row }) => ({ ...row, updatedAt: updated }));
  }
}
