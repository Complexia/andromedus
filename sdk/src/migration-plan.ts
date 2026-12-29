// Same validation in the offline planner and owner-confirmed import.
// Only scoped starter rows. Preserve app IDs for references. INSERT (never
// replace) fails the whole transaction on a duplicate ID.
type Row = Record<string, unknown>;
const record = (v: unknown): v is Row =>
  !!v && typeof v === "object" && !Array.isArray(v);
const invalid = (message: string): never => {
  throw new Error(message);
};
const name = (value: string) => {
  if (
    !/^[a-zA-Z][a-zA-Z0-9_]{0,62}$/.test(value) ||
    /^(sqlite|andromedus|live_|dev_|auth|sessions?|credentials?|tokens?|accounts?|users?|passwords?|secrets?|keys?)/i.test(
      value,
    )
  )
    invalid("Choose application tables only.");
  return value;
};
export function migrationPlan(
  source: unknown,
  tables: string[],
  mapping: unknown,
) {
  if (
    !record(source) ||
    !record(source.tables) ||
    !record(mapping) ||
    !tables.length ||
    new Set(tables).size !== tables.length
  )
    throw Error("Select tables and supply a mapping object.");
  const users = new Set<string>(),
    organizations = new Set<string>(),
    missing = new Set<string>();
  const mapped = (kind: "user" | "organization", value: unknown) => {
    if (typeof value !== "string" || !/^[\w.-]{1,128}$/.test(value))
      throw Error("Expected an explicit local identity.");
    const key = kind + ":" + value;
    const target = Object.hasOwn(mapping, key) ? mapping[key] : undefined;
    if (target === undefined) {
      missing.add(key);
      return value;
    }
    if (typeof target !== "string" || !/^[\w.-]{1,128}$/.test(target))
      throw Error("Invalid identity mapping.");
    (kind === "user" ? users : organizations).add(target);
    return target;
  };
  const rows: Record<string, Row[]> = Object.create(null);
  let count = 0;
  for (const table of tables) {
    const raw = source.tables[name(table)];
    if (!Array.isArray(raw)) throw Error("Missing table " + table);
    rows[table] = raw.map((item: unknown) => {
      if (++count > 50)
        throw Error("Select at most 50 rows for a single atomic import.");
      if (
        !record(item) ||
        typeof item._id !== "string" ||
        !item._id ||
        typeof item.scopeId !== "string"
      )
        throw Error("Expected scoped starter rows with _id and scopeId.");
      const row = { ...item };
      for (const [column, value] of Object.entries(item)) {
        if (
          !/^(_id|_creationTime|[a-zA-Z]\w{0,62})$/.test(column) ||
          /secret|credential|token|password|apikey|session|privatekey/i.test(
            column,
          ) ||
          (value !== null &&
            !["string", "boolean", "number"].includes(typeof value)) ||
          (typeof value === "string" &&
            /and_(sec|dp|cli|claim|jwt)_/.test(value))
        )
          throw Error(
            "Unsupported column, nested value or credential. Remove it before importing.",
          );
        if (column === "scopeId") {
          const match = /^(user|organization):(.+)$/.exec(String(value));
          if (!match)
            throw Error("Only private and organization data can be imported.");
          row[column] =
            match[1] +
            ":" +
            mapped(match[1] as "user" | "organization", match[2]);
        }
        if (
          value &&
          /^(userId|ownerId|createdBy|approvedBy|assignee|assigneeId|authorId|updatedBy)$/.test(
            column,
          )
        )
          row[column] = mapped("user", value);
      }
      return row;
    });
  }
  if (!count || new TextEncoder().encode(JSON.stringify(rows)).length > 24576)
    invalid("Select 1–50 rows totaling at most 24 KiB.");
  return {
    rows,
    count,
    missing: [...missing],
    users: [...users],
    organizations: [...organizations],
  };
}
