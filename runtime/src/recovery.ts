import type { LiveSql } from "./hub-core";
import type { RowChange } from "./reactivity";
import type { SchemaSnapshot } from "./schema-sql";
import { LiveError } from "./types";

const HOUR = 3_600_000;
const POLICY = "recovery:policy";
const MAX_HISTORY = 512;
const MAX_POINT = 1_500_000;
const size = (json: string) => new TextEncoder().encode(json).byteLength;
type Row = Record<string, unknown>;
type Tables = Record<string, Row[]>;
type Copy = { schema: SchemaSnapshot | null; tables: Tables };
type Policy = { hours: number; next: number | null; failure: string | null };
type RecordRow = { seq: number; kind: string; ts: number; body: string };
type Delta = { table: string; id: string; row: Row | null };
const gap = () =>
  new LiveError(
    "conflict",
    "Incomplete recovery history. Select an explicit retained point or a newer base.",
    409,
  );

// The application tables, points and deltas live in the same SQLite hub.
// No writes to the journal on the default path. It never replays arbitrary
// SQL, executes user functions or writes a restore into the source project.
export class Recovery {
  private policy?: Policy;
  constructor(
    private sql: LiveSql,
    private now: () => number,
    private copy: () => Copy,
    private budget: (bytes: number) => void,
  ) {}

  load() {
    const value = this.sql.exec<{ value: string }>("SELECT value FROM _live_meta WHERE key=?", POLICY)[0]?.value;
    this.policy = value ? JSON.parse(value) : undefined;
  }

  clear() {
    this.policy = undefined;
  }

  get due() {
    return this.policy?.next ?? null;
  }

  private save(policy: Policy) {
    this.sql.exec("INSERT OR REPLACE INTO _live_meta (key, value) VALUES (?, ?)", POLICY, JSON.stringify(policy));
    this.policy = policy;
  }

  private append(kind: string, body = "") {
    const bytes = size(body);
    if (bytes) this.budget(bytes);
    const ts = this.now();
    this.sql.exec("INSERT INTO _live_recovery (kind,ts,body,bytes) VALUES (?, ?, ?, ?)", kind, ts, body, bytes);
    if (kind === "point" || kind === "migration") {
      this.sql.exec(`DELETE FROM _live_recovery WHERE kind IN ('point','migration') AND seq <
        (SELECT seq FROM _live_recovery WHERE kind IN ('point','migration') ORDER BY seq DESC LIMIT 1 OFFSET 5)`);
    }
    // Keep at most 512 recent records in addition to six independent base
    // images. A missing sequence always makes timestamp replay fail closed.
    this.sql.exec(
      `DELETE FROM _live_recovery WHERE seq =
      (SELECT MAX(seq) FROM _live_recovery) - ? AND kind NOT IN ('point','migration')`,
      MAX_HISTORY,
    );
  }

  private checkpoint(kind = "point") {
    const data = this.copy();
    if (!data.schema) throw new LiveError("conflict", "Deploy a schema before enabling recovery.", 409);
    const body = JSON.stringify(data);
    if (size(body) > MAX_POINT)
      throw new LiveError("payload_too_large", "Recovery base exceeds 1,500,000 bytes.", 413);
    this.append(kind, body);
  }

  // Capped writes per hosted mutation. Read the final SQL representation
  // once per affected key to preserve JSON, nulls and vector precision.
  commit(changes: RowChange[], read: (table: string, id: string) => Row | null) {
    if (this.due === null || !changes.length) return;
    if (changes.length > 100) return this.barrier();
    let body: string;
    try {
      const entries = new Map<string, string>();
      let bytes = 2;
      for (const { table, id } of changes) {
        const key = JSON.stringify([table, id]);
        if (entries.has(key)) continue;
        const entry = JSON.stringify({ table, id, row: read(table, id) } satisfies Delta);
        bytes += size(entry) + 1;
        if (bytes > 32768) return this.barrier();
        entries.set(key, entry);
      }
      body = "[" + [...entries.values()].join(",") + "]";
    } catch {
      return this.barrier();
    }
    this.append("delta", body);
  }

  barrier() {
    if (this.due !== null) this.append("gap");
  }

  beforeMigration() {
    if (this.due === null) return;
    this.checkpoint("migration");
    this.barrier();
  }

  tick() {
    const policy = this.policy;
    if (!policy?.next || this.now() < policy.next) return;
    let failure: string | null = null;
    try {
      this.checkpoint();
    } catch (error) {
      failure = error instanceof LiveError ? error.code : "unavailable";
    }
    this.save({ ...policy, failure, next: this.now() + policy.hours * HOUR });
  }

  run(body: Record<string, unknown>, project: string) {
    const { action, confirm, hours, at, point } = body;
    if (action !== "plan" && action !== "status" && confirm !== project)
      throw new LiveError("forbidden", "Confirm the source project.");
    if (action === "schedule" || action === "checkpoint") {
      if (
        action === "schedule" &&
        !(typeof hours === "number" && Number.isInteger(hours) && hours >= 1 && hours <= 24)
      )
        throw new LiveError("invalid", "Choose an interval of 1 to 24 hours.");
      this.sql.exec(`CREATE TABLE IF NOT EXISTS _live_recovery (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, ts INTEGER NOT NULL, body TEXT NOT NULL, bytes INTEGER NOT NULL)`);
      this.checkpoint();
      const interval = action === "schedule" ? Number(hours) : (this.policy?.hours ?? 0);
      this.save({ hours: interval, next: interval ? this.now() + interval * HOUR : null, failure: null });
      if (!interval) this.append("gap");
    } else if (action === "disable") {
      this.barrier();
      if (this.policy) this.save({ hours: 0, next: null, failure: null });
    } else if (action === "plan" || action === "branch") {
      if ((at === undefined) === (point === undefined))
        throw new LiveError("invalid", "Choose a timestamp or point.");
      if (point !== undefined && !(typeof point === "number" && Number.isSafeInteger(point) && point > 0))
        throw new LiveError("invalid", "Invalid point.");
      if (at !== undefined && !(typeof at === "number" && Number.isSafeInteger(at) && at > 0 && at <= this.now()))
        throw new LiveError("invalid", "Use a past timestamp.");
      const base =
        this.policy &&
        this.sql.exec<RecordRow>(
          `SELECT * FROM _live_recovery WHERE kind IN ('point','migration') AND ${point ? "seq=?" : "ts<=?"} ORDER BY seq DESC LIMIT 1`,
          point ?? at,
        )[0];
      if (!base) throw new LiveError("not_found", "No retained recovery point.", 404);
      const { schema, tables }: { schema: SchemaSnapshot; tables: Tables } = JSON.parse(base.body);
      const applied = point ? 0 : this.replay(base, Number(at), tables);
      const details = {
        project,
        point: base.seq,
        capturedAt: base.ts,
        applied,
        schemaVersion: schema.version,
        rows: Object.fromEntries(Object.entries(tables).map(([k, v]) => [k, v.length])),
      };
      if (action === "plan") return details;
      return { ...details, schema, tables };
    } else if (action !== "status") throw new LiveError("invalid", "Unknown recovery action.");
    const history = this.policy
      ? this.sql.exec(
          `SELECT seq AS point,ts AS capturedAt,kind,bytes FROM _live_recovery
       WHERE kind IN ('point','migration') OR seq=(SELECT MAX(seq) FROM _live_recovery WHERE kind='gap') ORDER BY seq DESC`,
        )
      : [];
    return { project, schedule: this.policy ?? null, history };
  }

  private replay(base: RecordRow, at: number, tables: Tables) {
    const maps = new Map(
      Object.entries(tables).map(([table, rows]) => [table, new Map(rows.map((r) => [r._id, r]))]),
    );
    for (const [name, rows] of maps) if (rows.size !== tables[name]!.length) throw gap();
    const changes = this.sql.exec<{ seq: number; ts: number; kind: string }>(
      "SELECT seq,ts,kind FROM _live_recovery WHERE seq>? ORDER BY seq",
      base.seq,
    );
    let seq = base.seq,
      ts = base.ts;
    for (const change of changes) {
      if (change.seq !== seq + 1 || change.ts < ts) throw gap();
      if (change.ts > at) break;
      if (change.kind !== "delta") throw gap();
      const blob = this.sql.exec<{ body: string }>("SELECT body FROM _live_recovery WHERE seq=?", change.seq)[0]!;
      for (const { table, id, row } of JSON.parse(blob.body) as Delta[]) {
        const rows = maps.get(table);
        if (!rows) throw gap();
        if (row) rows.set(id, row);
        else rows.delete(id);
      }
      ts = change.ts;
      seq++;
    }
    for (const [name, rows] of maps) tables[name] = [...rows.values()];
    if (size(JSON.stringify(tables)) > MAX_POINT)
      throw new LiveError("payload_too_large", "Branch exceeds recovery limit.", 413);
    return seq - base.seq;
  }
}
