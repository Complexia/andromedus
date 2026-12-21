// Client-safe helpers for row changes published by `createPostgresLive`
// (`andromedus/postgres`). Zero dependencies and no server imports, so the
// same module works in browsers, React Native, Workers, Node and Bun.

/** Default event name used for committed Postgres row changes. */
export const ROW_CHANGE_EVENT = "row.change";

export type RowChangeOp = "insert" | "update" | "delete";

/**
 * Payload of a `row.change` topic event.
 *
 * - `row` is the committed row after the change (`null` for deletes), after the
 *   route's optional `row` projection removed private columns.
 * - `before` is only present when the publisher enabled `includeBefore`.
 * - `commitSeq` is the outbox sequence when delivered by the relay.
 * - Delivery is at least once: apply events idempotently (see `applyRowChange`).
 */
export interface RowChangeEvent<Row extends Record<string, unknown> = Record<string, unknown>> {
  table: string;
  op: RowChangeOp;
  id: string;
  row: Row | null;
  before?: Row | null;
  commitSeq?: number;
  ts: number;
}

export function isRowChangeEvent(value: unknown): value is RowChangeEvent {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const v = value as Record<string, unknown>;
  return (
    typeof v.table === "string" &&
    (v.op === "insert" || v.op === "update" || v.op === "delete") &&
    typeof v.id === "string" &&
    (v.row === null || (typeof v.row === "object" && !Array.isArray(v.row)))
  );
}

export interface ApplyRowChangeOptions<Row extends Record<string, unknown>> {
  /** Only apply changes for this table (recommended when a topic carries several tables). */
  table?: string;
  /** Column holding the row id in the cached list (default `"id"`). */
  idKey?: keyof Row & string;
  /**
   * Whether the changed row still belongs in this list, e.g. `(row) => row.listId === listId`.
   * Rows that no longer match are removed, so a row moved to another list disappears here.
   */
  belongs?: (row: Row) => boolean;
  /** Keep the list sorted after inserting or updating. New rows are appended otherwise. */
  sort?: (a: Row, b: Row) => number;
  /**
   * The row's version, e.g. an `updated_at` column or a revision counter.
   * When set, a change whose row is older than the cached row is ignored, so
   * a redelivered or late event cannot bring back stale data. Without it, the
   * latest event to arrive wins until the next refetch.
   */
  version?: (keyof Row & string) | ((row: Row) => number | string | Date | null | undefined);
}

function rowVersion<Row extends Record<string, unknown>>(
  row: Row,
  version: NonNullable<ApplyRowChangeOptions<Row>["version"]>,
): number | null {
  const value = typeof version === "function" ? version(row) : row[version];
  if (value instanceof Date) return value.getTime();
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value === "string" && value) {
    const n = Number(value);
    if (Number.isFinite(n)) return n;
    const t = Date.parse(value);
    return Number.isNaN(t) ? null : t;
  }
  return null;
}

/**
 * Applies a `row.change` event to a cached list and returns the next list, or
 * `undefined` when the event does not apply (so `useLiveQuery` refetches).
 * Idempotent: replaying the same event yields the same list. Pass `version`
 * to also ignore changes older than the cached row.
 *
 * ```tsx
 * const { data } = useLiveQuery({
 *   queryKey: ["todos", listId],
 *   queryFn: () => fetch(`/api/todos?list=${listId}`).then((r) => r.json()),
 *   topic: `todos:list:${listId}`,
 *   onEvent: (prev, event) =>
 *     applyRowChange(prev, event.payload, { table: "todos", belongs: (t) => t.list_id === listId }),
 * });
 * ```
 */
export function applyRowChange<Row extends Record<string, unknown>>(
  previous: readonly Row[] | undefined,
  payload: unknown,
  options: ApplyRowChangeOptions<Row> = {},
): Row[] | undefined {
  if (!Array.isArray(previous) || !isRowChangeEvent(payload)) return undefined;
  if (options.table !== undefined && payload.table !== options.table) return undefined;
  const idKey = options.idKey ?? "id";
  const id = payload.id;
  const index = previous.findIndex((row) => row != null && String(row[idKey]) === id);
  const row = payload.row as Row | null;
  const keep = row !== null && payload.op !== "delete" && (options.belongs ? options.belongs(row) : true);

  // An older update must not overwrite or remove a newer cached row.
  if (index !== -1 && row !== null && payload.op !== "delete" && options.version !== undefined) {
    const cached = rowVersion(previous[index]!, options.version);
    const incoming = rowVersion(row, options.version);
    if (cached !== null && incoming !== null && incoming < cached) return previous as Row[];
  }

  if (!keep) {
    if (index === -1) return previous as Row[];
    return [...previous.slice(0, index), ...previous.slice(index + 1)];
  }

  const next = [...previous];
  if (index === -1) next.push(row);
  else next[index] = row;
  if (options.sort) next.sort(options.sort);
  return next;
}
