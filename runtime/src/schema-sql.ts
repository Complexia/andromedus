import { LiveError } from "./types";

// ---------------------------------------------------------------------------
// Schema snapshot types (aligned with Andromedus Phase 2 SDK)
// ---------------------------------------------------------------------------

export type SqlColumnType = "TEXT" | "REAL" | "INTEGER" | "BOOLEAN" | "JSON";

export interface SchemaColumnSpec {
  name: string;
  sqlType: SqlColumnType;
  optional: boolean;
  nullable: boolean;
}

export interface SchemaIndexSpec {
  name: string;
  fields: string[];
  unique?: boolean;
}

export interface SchemaSearchIndexSpec {
  name: string;
  searchField: string;
  filterFields?: string[];
}

export interface SchemaVectorIndexSpec {
  name: string;
  vectorField: string;
  dimensions: number;
  filterFields?: string[];
}

export interface SchemaTableSpec {
  name: string;
  columns: SchemaColumnSpec[];
  indexes: SchemaIndexSpec[];
  searchIndexes?: SchemaSearchIndexSpec[];
  vectorIndexes?: SchemaVectorIndexSpec[];
}

export interface SchemaSnapshot {
  version: number;
  tables: SchemaTableSpec[];
}

export interface SchemaSnapshotInput {
  version: number;
  tables: SchemaTableSpec[] | Record<string, SchemaTableSpec>;
}

export interface SchemaDiffResult {
  statements: string[];
  warnings: string[];
  destructiveChanges: string[];
  tables: string[];
}

export type SqlValidationMode = "read" | "write";

export interface ValidatedSqlQuery {
  sql: string;
  mode: SqlValidationMode;
  tables: string[];
  mutatedTables: string[];
}

// ---------------------------------------------------------------------------
// Identifier & schema validation
// ---------------------------------------------------------------------------

export const SCHEMA_IDENTIFIER_RE = /^[a-zA-Z][a-zA-Z0-9_]{0,62}$/;
export const MAX_SQL_QUERY_LENGTH = 64 * 1024;
export const MAX_SCHEMA_TABLES = 256;
export const MAX_SCHEMA_COLUMNS_PER_TABLE = 256;
export const MAX_SCHEMA_INDEXES_PER_TABLE = 64;

const VALID_SQL_COLUMN_TYPES = new Set<SqlColumnType>(["TEXT", "REAL", "INTEGER", "BOOLEAN", "JSON"]);

const RESERVED_TABLE_PREFIXES = ["_", "sqlite_", "live_queue_", "live_workflow_", "dev_"] as const;

const RESERVED_TABLE_WORDS = new Set([
  "select",
  "table",
  "index",
  "where",
  "from",
  "order",
  "group",
  "limit",
]);

const SYSTEM_COLUMNS = new Set(["_id", "_creationTime"]);
const SYSTEM_COLUMNS_LOWER = new Set(["_id", "_creationtime"]);

const INTERNAL_TABLE_PREFIXES_ANYWHERE = ["_live_", "live_queue_", "live_workflow_", "sqlite_", "pragma_"] as const;

export function isInternalTableName(name: string): boolean {
  const lower = name.toLowerCase();
  if (lower.startsWith("_")) return true;
  for (const prefix of RESERVED_TABLE_PREFIXES) {
    if (lower.startsWith(prefix)) return true;
  }
  if (lower.startsWith("pragma_")) return true;
  return false;
}

export function validateTableName(name: string): string {
  if (typeof name !== "string" || name.length === 0) {
    throw new LiveError("invalid", "Table name must be a non-empty string.");
  }
  const lower = name.toLowerCase();
  for (const prefix of RESERVED_TABLE_PREFIXES) {
    if (lower.startsWith(prefix)) {
      throw new LiveError(
        "invalid",
        `Table name ${JSON.stringify(name)} uses reserved prefix ${JSON.stringify(prefix)}.`,
      );
    }
  }
  if (!SCHEMA_IDENTIFIER_RE.test(name)) {
    throw new LiveError(
      "invalid",
      `Invalid table name ${JSON.stringify(name)}: must match /^[a-zA-Z][a-zA-Z0-9_]{0,62}$/.`,
    );
  }
  if (RESERVED_TABLE_WORDS.has(lower)) {
    throw new LiveError("invalid", `Table name ${JSON.stringify(name)} is a reserved SQL keyword.`);
  }
  return name;
}

export function validateColumnName(name: string): string {
  if (typeof name !== "string" || name.length === 0) {
    throw new LiveError("invalid", "Column name must be a non-empty string.");
  }
  if (SYSTEM_COLUMNS.has(name) || SYSTEM_COLUMNS_LOWER.has(name.toLowerCase())) {
    throw new LiveError(
      "invalid",
      `Column name ${JSON.stringify(name)} is reserved and automatically managed by Andromedus.`,
    );
  }
  if (!SCHEMA_IDENTIFIER_RE.test(name)) {
    throw new LiveError(
      "invalid",
      `Invalid column name ${JSON.stringify(name)}: must match /^[a-zA-Z][a-zA-Z0-9_]{0,62}$/.`,
    );
  }
  return name;
}

export function validateIndexName(name: string): string {
  if (typeof name !== "string" || name.length === 0) {
    throw new LiveError("invalid", "Index name must be a non-empty string.");
  }
  if (!SCHEMA_IDENTIFIER_RE.test(name)) {
    throw new LiveError(
      "invalid",
      `Invalid index name ${JSON.stringify(name)}: must match /^[a-zA-Z][a-zA-Z0-9_]{0,62}$/.`,
    );
  }
  return name;
}

export function normalizeSchemaSnapshot(input: unknown): SchemaSnapshot {
  if (!input || typeof input !== "object" || Array.isArray(input)) {
    throw new LiveError("invalid", "Schema snapshot must be a JSON object.");
  }
  const raw = input as Record<string, unknown>;
  const version = raw.version;
  if (typeof version !== "number" || !Number.isInteger(version) || version < 0) {
    throw new LiveError("invalid", "Schema snapshot requires a non-negative integer version.");
  }

  let rawTables: unknown[];
  if (Array.isArray(raw.tables)) {
    rawTables = raw.tables;
  } else if (raw.tables && typeof raw.tables === "object") {
    rawTables = Object.entries(raw.tables as Record<string, unknown>).map(([key, value]) => {
      if (value && typeof value === "object" && !Array.isArray(value)) {
        const obj = value as Record<string, unknown>;
        if (obj.name === undefined) {
          return { ...obj, name: key };
        }
        if (typeof obj.name === "string" && obj.name !== key) {
          throw new LiveError(
            "invalid",
            `Table map key ${JSON.stringify(key)} does not match table.name ${JSON.stringify(obj.name)}.`,
          );
        }
      }
      return value;
    });
  } else {
    throw new LiveError("invalid", "Schema snapshot requires a tables array or record map.");
  }

  if (rawTables.length > MAX_SCHEMA_TABLES) {
    throw new LiveError("invalid", `Schema snapshot exceeds max table limit (${MAX_SCHEMA_TABLES}).`);
  }

  const seenTables = new Set<string>();
  const tables: SchemaTableSpec[] = [];

  for (const rawTable of rawTables) {
    if (!rawTable || typeof rawTable !== "object" || Array.isArray(rawTable)) {
      throw new LiveError("invalid", "Each table specification must be an object.");
    }
    const t = rawTable as Record<string, unknown>;
    const tableName = validateTableName(t.name as string);
    const tableLower = tableName.toLowerCase();
    if (seenTables.has(tableLower)) {
      throw new LiveError("invalid", `Duplicate table name ${JSON.stringify(tableName)} in schema snapshot.`);
    }
    seenTables.add(tableLower);

    if (!Array.isArray(t.columns)) {
      throw new LiveError("invalid", `Table ${JSON.stringify(tableName)} requires a columns array.`);
    }
    if (t.columns.length > MAX_SCHEMA_COLUMNS_PER_TABLE) {
      throw new LiveError(
        "invalid",
        `Table ${JSON.stringify(tableName)} exceeds max column limit (${MAX_SCHEMA_COLUMNS_PER_TABLE}).`,
      );
    }

    const seenCols = new Map<string, string>();
    const columns: SchemaColumnSpec[] = [];
    for (const rawCol of t.columns) {
      if (!rawCol || typeof rawCol !== "object" || Array.isArray(rawCol)) {
        throw new LiveError("invalid", `Each column in table ${JSON.stringify(tableName)} must be an object.`);
      }
      const c = rawCol as Record<string, unknown>;
      const colName = validateColumnName(c.name as string);
      const colLower = colName.toLowerCase();
      if (seenCols.has(colLower)) {
        throw new LiveError(
          "invalid",
          `Duplicate column name ${JSON.stringify(colName)} in table ${JSON.stringify(tableName)}.`,
        );
      }
      if (typeof c.sqlType !== "string" || !VALID_SQL_COLUMN_TYPES.has(c.sqlType as SqlColumnType)) {
        throw new LiveError(
          "invalid",
          `Invalid sqlType ${JSON.stringify(c.sqlType)} for column "${tableName}.${colName}". Expected TEXT, REAL, INTEGER, BOOLEAN, or JSON.`,
        );
      }
      if (typeof c.optional !== "boolean") {
        throw new LiveError("invalid", `Column "${tableName}.${colName}" requires boolean optional flag.`);
      }
      if (typeof c.nullable !== "boolean") {
        throw new LiveError("invalid", `Column "${tableName}.${colName}" requires boolean nullable flag.`);
      }
      seenCols.set(colLower, colName);
      columns.push({
        name: colName,
        sqlType: c.sqlType as SqlColumnType,
        optional: c.optional,
        nullable: c.nullable,
      });
    }

    const resolveValidField = (field: unknown, contextLabel: string): string => {
      if (typeof field !== "string" || field.length === 0) {
        throw new LiveError("invalid", `${contextLabel} field must be a non-empty string.`);
      }
      if (field === "_id" || field === "_creationTime") return field;
      const canonical = seenCols.get(field.toLowerCase());
      if (!canonical) {
        throw new LiveError(
          "invalid",
          `${contextLabel} references unknown column ${JSON.stringify(field)} in table ${JSON.stringify(tableName)}.`,
        );
      }
      return canonical;
    };

    if (!Array.isArray(t.indexes)) {
      throw new LiveError("invalid", `Table ${JSON.stringify(tableName)} requires an indexes array.`);
    }
    if (t.indexes.length > MAX_SCHEMA_INDEXES_PER_TABLE) {
      throw new LiveError(
        "invalid",
        `Table ${JSON.stringify(tableName)} exceeds max index limit (${MAX_SCHEMA_INDEXES_PER_TABLE}).`,
      );
    }

    const seenIndexes = new Set<string>();
    const indexes: SchemaIndexSpec[] = [];
    for (const rawIdx of t.indexes) {
      if (!rawIdx || typeof rawIdx !== "object" || Array.isArray(rawIdx)) {
        throw new LiveError("invalid", `Each index in table ${JSON.stringify(tableName)} must be an object.`);
      }
      const idx = rawIdx as Record<string, unknown>;
      const idxName = validateIndexName(idx.name as string);
      const idxLower = idxName.toLowerCase();
      if (seenIndexes.has(idxLower)) {
        throw new LiveError(
          "invalid",
          `Duplicate index name ${JSON.stringify(idxName)} in table ${JSON.stringify(tableName)}.`,
        );
      }
      seenIndexes.add(idxLower);

      if (!Array.isArray(idx.fields) || idx.fields.length === 0) {
        throw new LiveError(
          "invalid",
          `Index ${JSON.stringify(idxName)} on table ${JSON.stringify(tableName)} requires a non-empty fields array.`,
        );
      }
      const fields = idx.fields.map((f) => resolveValidField(f, `Index "${tableName}.${idxName}"`));
      if (idx.unique !== undefined && typeof idx.unique !== "boolean") {
        throw new LiveError(
          "invalid",
          `Index "${tableName}.${idxName}" unique flag must be a boolean if provided.`,
        );
      }
      indexes.push({
        name: idxName,
        fields,
        ...(idx.unique !== undefined ? { unique: idx.unique } : {}),
      });
    }

    let searchIndexes: SchemaSearchIndexSpec[] | undefined;
    if (t.searchIndexes !== undefined) {
      if (!Array.isArray(t.searchIndexes)) {
        throw new LiveError("invalid", `Table ${JSON.stringify(tableName)} searchIndexes must be an array.`);
      }
      searchIndexes = t.searchIndexes.map((rawSi) => {
        if (!rawSi || typeof rawSi !== "object" || Array.isArray(rawSi)) {
          throw new LiveError("invalid", `Each searchIndex in table ${JSON.stringify(tableName)} must be an object.`);
        }
        const si = rawSi as Record<string, unknown>;
        const siName = validateIndexName(si.name as string);
        const searchField = resolveValidField(si.searchField, `Search index "${tableName}.${siName}"`);
        let filterFields: string[] | undefined;
        if (si.filterFields !== undefined) {
          if (!Array.isArray(si.filterFields)) {
            throw new LiveError("invalid", `Search index "${tableName}.${siName}" filterFields must be an array.`);
          }
          filterFields = si.filterFields.map((f) =>
            resolveValidField(f, `Search index "${tableName}.${siName}" filterField`),
          );
        }
        return {
          name: siName,
          searchField,
          ...(filterFields ? { filterFields } : {}),
        };
      });
    }

    let vectorIndexes: SchemaVectorIndexSpec[] | undefined;
    if (t.vectorIndexes !== undefined) {
      if (!Array.isArray(t.vectorIndexes)) {
        throw new LiveError("invalid", `Table ${JSON.stringify(tableName)} vectorIndexes must be an array.`);
      }
      vectorIndexes = t.vectorIndexes.map((rawVi) => {
        if (!rawVi || typeof rawVi !== "object" || Array.isArray(rawVi)) {
          throw new LiveError("invalid", `Each vectorIndex in table ${JSON.stringify(tableName)} must be an object.`);
        }
        const vi = rawVi as Record<string, unknown>;
        const viName = validateIndexName(vi.name as string);
        const vectorField = resolveValidField(vi.vectorField, `Vector index "${tableName}.${viName}"`);
        if (typeof vi.dimensions !== "number" || !Number.isInteger(vi.dimensions) || vi.dimensions <= 0) {
          throw new LiveError(
            "invalid",
            `Vector index "${tableName}.${viName}" requires a positive integer dimensions value.`,
          );
        }
        let filterFields: string[] | undefined;
        if (vi.filterFields !== undefined) {
          if (!Array.isArray(vi.filterFields)) {
            throw new LiveError("invalid", `Vector index "${tableName}.${viName}" filterFields must be an array.`);
          }
          filterFields = vi.filterFields.map((f) =>
            resolveValidField(f, `Vector index "${tableName}.${viName}" filterField`),
          );
        }
        return {
          name: viName,
          vectorField,
          dimensions: vi.dimensions,
          ...(filterFields ? { filterFields } : {}),
        };
      });
    }

    tables.push({
      name: tableName,
      columns,
      indexes,
      ...(searchIndexes ? { searchIndexes } : {}),
      ...(vectorIndexes ? { vectorIndexes } : {}),
    });
  }

  return { version, tables };
}

export function validateSchemaSnapshot(input: unknown): SchemaSnapshot {
  return normalizeSchemaSnapshot(input);
}

// ---------------------------------------------------------------------------
// Forward-only SQLite DDL diff & compiler
// ---------------------------------------------------------------------------

function quoteIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

function sqliteColumnType(sqlType: SqlColumnType): string {
  switch (sqlType) {
    case "TEXT":
      return "TEXT";
    case "REAL":
      return "REAL";
    case "INTEGER":
      return "INTEGER";
    case "BOOLEAN":
      return "INTEGER";
    case "JSON":
      return "TEXT";
  }
}

function sqliteDefaultLiteral(sqlType: SqlColumnType): string {
  switch (sqlType) {
    case "TEXT":
      return "''";
    case "REAL":
      return "0";
    case "INTEGER":
      return "0";
    case "BOOLEAN":
      return "0";
    case "JSON":
      return "'null'";
  }
}

function compileIndexDdl(tableName: string, index: SchemaIndexSpec): string {
  const uniqueSql = index.unique ? "UNIQUE " : "";
  const idxIdent = quoteIdent(`idx_${tableName}_${index.name}`);
  const colsSql = index.fields.map((f) => quoteIdent(f)).join(", ");
  return `CREATE ${uniqueSql}INDEX IF NOT EXISTS ${idxIdent} ON ${quoteIdent(tableName)} (${colsSql})`;
}

function compileCreateTableDdl(table: SchemaTableSpec): string {
  const colDefs: string[] = [
    `"_id" TEXT PRIMARY KEY NOT NULL`,
    `"_creationTime" REAL NOT NULL`,
  ];
  for (const col of table.columns) {
    const typeSql = sqliteColumnType(col.sqlType);
    const notNullSql = col.optional || col.nullable ? "" : " NOT NULL";
    colDefs.push(`${quoteIdent(col.name)} ${typeSql}${notNullSql}`);
  }
  return `CREATE TABLE IF NOT EXISTS ${quoteIdent(table.name)} (${colDefs.join(", ")})`;
}

function compileAddColumnDdl(tableName: string, col: SchemaColumnSpec): { sql: string; usedDefault: string | null } {
  const typeSql = sqliteColumnType(col.sqlType);
  if (col.optional || col.nullable) {
    return {
      sql: `ALTER TABLE ${quoteIdent(tableName)} ADD COLUMN ${quoteIdent(col.name)} ${typeSql}`,
      usedDefault: null,
    };
  }
  const def = sqliteDefaultLiteral(col.sqlType);
  return {
    sql: `ALTER TABLE ${quoteIdent(tableName)} ADD COLUMN ${quoteIdent(col.name)} ${typeSql} NOT NULL DEFAULT ${def}`,
    usedDefault: def,
  };
}

function indexesMatch(a: SchemaIndexSpec, b: SchemaIndexSpec): boolean {
  if (Boolean(a.unique) !== Boolean(b.unique)) return false;
  if (a.fields.length !== b.fields.length) return false;
  for (let i = 0; i < a.fields.length; i++) {
    if (a.fields[i]!.toLowerCase() !== b.fields[i]!.toLowerCase()) return false;
  }
  return true;
}

export function diffAndCompileSqliteSchema(
  previous: SchemaSnapshot | SchemaSnapshotInput | null,
  nextInput: SchemaSnapshot | SchemaSnapshotInput,
): SchemaDiffResult {
  const prev = previous ? normalizeSchemaSnapshot(previous) : null;
  const next = normalizeSchemaSnapshot(nextInput);
  const statements: string[] = [];
  const warnings: string[] = [];
  const destructiveChanges: string[] = [];

  const prevTables = new Map<string, SchemaTableSpec>();
  if (prev) {
    for (const t of prev.tables) {
      prevTables.set(t.name.toLowerCase(), t);
    }
  }

  const nextTableKeys = new Set<string>(next.tables.map((t) => t.name.toLowerCase()));

  // Detect removed tables (never auto-drop)
  if (prev) {
    for (const prevTable of prev.tables) {
      if (!nextTableKeys.has(prevTable.name.toLowerCase())) {
        destructiveChanges.push(
          `Table "${prevTable.name}" was removed from the schema; existing table was preserved (auto-drop disabled).`,
        );
      }
    }
  }

  // Forward-only table / column / index creation
  for (const table of next.tables) {
    const prevTable = prevTables.get(table.name.toLowerCase());
    if (!prevTable) {
      statements.push(compileCreateTableDdl(table));
      for (const idx of table.indexes) {
        statements.push(compileIndexDdl(table.name, idx));
      }
      continue;
    }

    const prevCols = new Map<string, SchemaColumnSpec>();
    for (const col of prevTable.columns) {
      prevCols.set(col.name.toLowerCase(), col);
    }
    const nextCols = new Map<string, SchemaColumnSpec>();
    for (const col of table.columns) {
      nextCols.set(col.name.toLowerCase(), col);
    }

    for (const prevCol of prevTable.columns) {
      if (!nextCols.has(prevCol.name.toLowerCase())) {
        destructiveChanges.push(
          `Column "${table.name}.${prevCol.name}" was removed from the schema; existing column was preserved (auto-drop disabled).`,
        );
      }
    }

    for (const nextCol of table.columns) {
      const prevCol = prevCols.get(nextCol.name.toLowerCase());
      if (!prevCol) {
        const { sql, usedDefault } = compileAddColumnDdl(table.name, nextCol);
        statements.push(sql);
        if (usedDefault !== null) {
          warnings.push(
            `Added required column "${table.name}.${nextCol.name}" with safe default ${usedDefault} for existing rows.`,
          );
        }
        continue;
      }

      if (prevCol.sqlType !== nextCol.sqlType) {
        destructiveChanges.push(
          `Column "${table.name}.${nextCol.name}" changed type from ${prevCol.sqlType} to ${nextCol.sqlType}; in-place column type migration is not supported.`,
        );
        continue;
      }

      const prevNullable = prevCol.optional || prevCol.nullable;
      const nextNullable = nextCol.optional || nextCol.nullable;
      if (prevNullable && !nextNullable) {
        destructiveChanges.push(
          `Column "${table.name}.${nextCol.name}" changed from optional/nullable to required non-nullable; existing rows may contain NULL.`,
        );
      } else if (!prevNullable && nextNullable) {
        warnings.push(
          `Column "${table.name}.${nextCol.name}" changed from required to optional/nullable; existing SQLite NOT NULL constraint remains in place without a table rebuild.`,
        );
      }
    }

    const prevIndexes = new Map<string, SchemaIndexSpec>();
    for (const idx of prevTable.indexes) {
      prevIndexes.set(idx.name.toLowerCase(), idx);
    }
    const nextIndexes = new Map<string, SchemaIndexSpec>();
    for (const idx of table.indexes) {
      nextIndexes.set(idx.name.toLowerCase(), idx);
    }

    for (const prevIdx of prevTable.indexes) {
      if (!nextIndexes.has(prevIdx.name.toLowerCase())) {
        destructiveChanges.push(
          `Index "${table.name}.${prevIdx.name}" was removed from the schema; existing index was preserved (auto-drop disabled).`,
        );
      }
    }

    for (const nextIdx of table.indexes) {
      const prevIdx = prevIndexes.get(nextIdx.name.toLowerCase());
      if (!prevIdx) {
        statements.push(compileIndexDdl(table.name, nextIdx));
      } else if (!indexesMatch(prevIdx, nextIdx)) {
        destructiveChanges.push(
          `Index "${table.name}.${nextIdx.name}" definition changed; existing index was preserved (in-place index modification is not supported).`,
        );
      }
    }
  }

  return {
    statements,
    warnings,
    destructiveChanges,
    tables: next.tables.map((t) => t.name),
  };
}

// ---------------------------------------------------------------------------
// SQL tokenizer, table extractor, and safety guard
// ---------------------------------------------------------------------------

type SqlTokenType = "word" | "ident" | "string" | "number" | "semicolon" | "punct";

interface SqlToken {
  type: SqlTokenType;
  value: string;
  start: number;
}

function tokenizeSql(sql: string): SqlToken[] {
  const tokens: SqlToken[] = [];
  const len = sql.length;
  let i = 0;

  while (i < len) {
    const ch = sql[i]!;

    // Whitespace
    if (/\s/.test(ch)) {
      i += 1;
      continue;
    }

    // Line comment: -- ...
    if (ch === "-" && sql[i + 1] === "-") {
      i += 2;
      while (i < len && sql[i] !== "\n") i += 1;
      continue;
    }

    // Block comment: /* ... */
    if (ch === "/" && sql[i + 1] === "*") {
      i += 2;
      let closed = false;
      while (i + 1 < len) {
        if (sql[i] === "*" && sql[i + 1] === "/") {
          i += 2;
          closed = true;
          break;
        }
        i += 1;
      }
      if (!closed) {
        throw new LiveError("invalid", "Unterminated SQL block comment.");
      }
      continue;
    }

    // Single-quoted string literal
    if (ch === "'") {
      const start = i;
      i += 1;
      let value = "";
      let closed = false;
      while (i < len) {
        if (sql[i] === "'") {
          if (sql[i + 1] === "'") {
            value += "'";
            i += 2;
            continue;
          }
          i += 1;
          closed = true;
          break;
        }
        value += sql[i];
        i += 1;
      }
      if (!closed) {
        throw new LiveError("invalid", "Unterminated SQL string literal.");
      }
      tokens.push({ type: "string", value, start });
      continue;
    }

    // Double-quoted or backtick-quoted identifier
    if (ch === '"' || ch === "`") {
      const start = i;
      const quote = ch;
      i += 1;
      let value = "";
      let closed = false;
      while (i < len) {
        if (sql[i] === quote) {
          if (sql[i + 1] === quote) {
            value += quote;
            i += 2;
            continue;
          }
          i += 1;
          closed = true;
          break;
        }
        value += sql[i];
        i += 1;
      }
      if (!closed) {
        throw new LiveError("invalid", "Unterminated quoted SQL identifier.");
      }
      tokens.push({ type: "ident", value, start });
      continue;
    }

    // Bracket-quoted identifier: [ident]
    if (ch === "[") {
      const start = i;
      i += 1;
      let value = "";
      let closed = false;
      while (i < len) {
        if (sql[i] === "]") {
          i += 1;
          closed = true;
          break;
        }
        value += sql[i];
        i += 1;
      }
      if (!closed) {
        throw new LiveError("invalid", "Unterminated bracketed SQL identifier.");
      }
      tokens.push({ type: "ident", value, start });
      continue;
    }

    // Semicolon
    if (ch === ";") {
      tokens.push({ type: "semicolon", value: ";", start: i });
      i += 1;
      continue;
    }

    // Numbers
    if (/[0-9]/.test(ch)) {
      const start = i;
      i += 1;
      while (i < len && /[0-9._eE+-]/.test(sql[i]!)) {
        if ((sql[i] === "+" || sql[i] === "-") && sql[i - 1] !== "e" && sql[i - 1] !== "E") {
          break;
        }
        i += 1;
      }
      tokens.push({ type: "number", value: sql.slice(start, i), start });
      continue;
    }

    // Unquoted word / keyword / identifier
    if (/[a-zA-Z_]/.test(ch)) {
      const start = i;
      i += 1;
      while (i < len && /[a-zA-Z0-9_$]/.test(sql[i]!)) i += 1;
      tokens.push({ type: "word", value: sql.slice(start, i), start });
      continue;
    }

    // Punctuation / operators
    tokens.push({ type: "punct", value: ch, start: i });
    i += 1;
  }

  return tokens;
}

const FORBIDDEN_KEYWORDS = new Set([
  "PRAGMA",
  "ATTACH",
  "DETACH",
  "VACUUM",
  "DROP",
  "ALTER",
  "CREATE",
  "REINDEX",
  "TRIGGER",
  "ANALYZE",
  "LOAD_EXTENSION",
]);

const FORBIDDEN_LEADING_KEYWORDS = new Set([
  ...FORBIDDEN_KEYWORDS,
  "BEGIN",
  "COMMIT",
  "ROLLBACK",
  "SAVEPOINT",
  "RELEASE",
  "EXPLAIN",
]);

const ALLOWED_WRITE_LEADING_KEYWORDS = new Set(["INSERT", "UPDATE", "DELETE", "REPLACE", "SELECT", "WITH"]);
const FROM_EXPR_FUNCTIONS = new Set(["TRIM", "EXTRACT", "SUBSTRING"]);
const CONFLICT_MODIFIERS = new Set(["ABORT", "FAIL", "IGNORE", "REPLACE", "ROLLBACK"]);
const CLAUSE_STOP_WORDS = new Set([
  "WHERE",
  "JOIN",
  "INNER",
  "LEFT",
  "RIGHT",
  "FULL",
  "CROSS",
  "NATURAL",
  "ON",
  "USING",
  "GROUP",
  "ORDER",
  "HAVING",
  "LIMIT",
  "OFFSET",
  "UNION",
  "INTERSECT",
  "EXCEPT",
  "SET",
  "VALUES",
  "RETURNING",
  "WINDOW",
  "INDEXED",
  "NOT",
]);

function isNameToken(tok: SqlToken | undefined): tok is SqlToken {
  return Boolean(tok && (tok.type === "word" || tok.type === "ident"));
}

function upperWord(tok: SqlToken | undefined): string {
  return tok && tok.type === "word" ? tok.value.toUpperCase() : "";
}

function collectCteNames(tokens: SqlToken[]): { cteNames: Set<string>; mainKeywordIndex: number } {
  const cteNames = new Set<string>();
  if (upperWord(tokens[0]) !== "WITH") {
    return { cteNames, mainKeywordIndex: 0 };
  }

  let i = 1;
  if (upperWord(tokens[i]) === "RECURSIVE") {
    i += 1;
  }

  while (i < tokens.length) {
    const nameTok = tokens[i];
    if (!isNameToken(nameTok)) break;
    cteNames.add(nameTok.value.toLowerCase());
    i += 1;

    // Optional column list: cte(a, b)
    if (tokens[i]?.type === "punct" && tokens[i]!.value === "(") {
      let depth = 1;
      i += 1;
      while (i < tokens.length && depth > 0) {
        if (tokens[i]?.type === "punct" && tokens[i]!.value === "(") depth += 1;
        else if (tokens[i]?.type === "punct" && tokens[i]!.value === ")") depth -= 1;
        i += 1;
      }
    }

    if (upperWord(tokens[i]) !== "AS") break;
    i += 1;

    // Optional NOT MATERIALIZED / MATERIALIZED
    if (upperWord(tokens[i]) === "NOT") i += 1;
    if (upperWord(tokens[i]) === "MATERIALIZED") i += 1;

    // CTE body: (...)
    if (tokens[i]?.type === "punct" && tokens[i]!.value === "(") {
      let depth = 1;
      i += 1;
      while (i < tokens.length && depth > 0) {
        if (tokens[i]?.type === "punct" && tokens[i]!.value === "(") depth += 1;
        else if (tokens[i]?.type === "punct" && tokens[i]!.value === ")") depth -= 1;
        i += 1;
      }
    }

    if (tokens[i]?.type === "punct" && tokens[i]!.value === ",") {
      i += 1;
      continue;
    }
    break;
  }

  return { cteNames, mainKeywordIndex: i };
}

interface ExtractedTablesInfo {
  referenced: string[];
  mutated: string[];
  forbiddenSchemaRefs: string[];
  forbiddenFunctionRefs: string[];
}

function analyzeTableReferences(tokens: SqlToken[]): ExtractedTablesInfo {
  const { cteNames } = collectCteNames(tokens);
  const referenced: string[] = [];
  const referencedSeen = new Set<string>();
  const mutated: string[] = [];
  const mutatedSeen = new Set<string>();
  const forbiddenSchemaRefs: string[] = [];
  const forbiddenFunctionRefs: string[] = [];

  const addRef = (name: string, isWrite: boolean) => {
    const lower = name.toLowerCase();
    if (cteNames.has(lower)) return;
    if (!referencedSeen.has(lower)) {
      referencedSeen.add(lower);
      referenced.push(name);
    }
    if (isWrite && !mutatedSeen.has(lower)) {
      mutatedSeen.add(lower);
      mutated.push(name);
    }
  };

  /**
   * Parses `[schema.]table` starting at index `idx`.
   * Returns next index after the table identifier (and optional schema prefix).
   */
  const readTableTarget = (idx: number, isWrite: boolean): number => {
    const tok = tokens[idx];
    if (!tok) return idx;
    if (tok.type === "punct" && tok.value === "(") {
      // Subquery: leave '(' for the outer scanner to traverse inside
      return idx;
    }
    if (!isNameToken(tok)) return idx;

    // Table-valued function in FROM/JOIN (e.g. json_each(...) or pragma_table_info(...)).
    // Note: In write contexts like `INSERT INTO todos (col1, col2)`, `(` is a column list!
    if (!isWrite && tokens[idx + 1]?.type === "punct" && tokens[idx + 1]!.value === "(") {
      const fnLower = tok.value.toLowerCase();
      if (fnLower.startsWith("pragma_") || fnLower.startsWith("sqlite_")) {
        forbiddenFunctionRefs.push(tok.value);
      }
      return idx + 1;
    }

    // Schema-qualified: schema.table
    if (tokens[idx + 1]?.type === "punct" && tokens[idx + 1]!.value === "." && isNameToken(tokens[idx + 2])) {
      const schemaName = tok.value;
      const tableName = tokens[idx + 2]!.value;
      if (schemaName.toLowerCase() !== "main") {
        forbiddenSchemaRefs.push(`${schemaName}.${tableName}`);
      }
      addRef(tableName, isWrite);
      return idx + 3;
    }

    addRef(tok.value, isWrite);
    return idx + 1;
  };

  const skipOptionalAlias = (idx: number): number => {
    let cursor = idx;
    if (upperWord(tokens[cursor]) === "AS" && isNameToken(tokens[cursor + 1])) {
      return cursor + 2;
    }
    const next = tokens[cursor];
    if (next && next.type === "ident") {
      return cursor + 1;
    }
    if (next && next.type === "word" && !CLAUSE_STOP_WORDS.has(next.value.toUpperCase())) {
      return cursor + 1;
    }
    return cursor;
  };

  const parenIsFromExprFunc: boolean[] = [];

  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i]!;

    if (tok.type === "punct" && tok.value === "(") {
      const prevW = upperWord(tokens[i - 1]);
      parenIsFromExprFunc.push(FROM_EXPR_FUNCTIONS.has(prevW));
      continue;
    }
    if (tok.type === "punct" && tok.value === ")") {
      parenIsFromExprFunc.pop();
      continue;
    }

    if (tok.type !== "word") continue;
    const upper = tok.value.toUpperCase();

    if (upper === "FROM") {
      // Ignore TRIM(... FROM ...), EXTRACT(... FROM ...), SUBSTRING(... FROM ...)
      if (parenIsFromExprFunc.length > 0 && parenIsFromExprFunc[parenIsFromExprFunc.length - 1]) {
        continue;
      }
      const isDeleteFrom = upperWord(tokens[i - 1]) === "DELETE";
      let cursor = i + 1;
      while (cursor < tokens.length) {
        if (tokens[cursor]?.type === "punct" && tokens[cursor]!.value === "(") {
          // Subquery in FROM; let outer loop inspect inside parens
          break;
        }
        const nextCursor = readTableTarget(cursor, isDeleteFrom);
        if (nextCursor === cursor) break;
        cursor = skipOptionalAlias(nextCursor);
        if (tokens[cursor]?.type === "punct" && tokens[cursor]!.value === ",") {
          cursor += 1;
          continue;
        }
        break;
      }
      i = Math.max(i, cursor - 1);
      continue;
    }

    if (upper === "JOIN") {
      const nextCursor = readTableTarget(i + 1, false);
      if (nextCursor > i + 1) {
        i = nextCursor - 1;
      }
      continue;
    }

    if (upper === "INTO") {
      // INSERT [OR <conflict>] INTO table | REPLACE INTO table
      const prev1 = upperWord(tokens[i - 1]);
      const prev3 = upperWord(tokens[i - 3]);
      const isInsertInto =
        prev1 === "INSERT" ||
        prev1 === "REPLACE" ||
        (CONFLICT_MODIFIERS.has(prev1) && upperWord(tokens[i - 2]) === "OR" && prev3 === "INSERT");
      if (isInsertInto) {
        const nextCursor = readTableTarget(i + 1, true);
        if (nextCursor > i + 1) {
          i = nextCursor - 1;
        }
      }
      continue;
    }

    if (upper === "UPDATE") {
      // Ignore ON CONFLICT (...) DO UPDATE SET ..., ON UPDATE ..., FOR UPDATE
      const prev = upperWord(tokens[i - 1]);
      if (prev === "DO" || prev === "ON" || prev === "FOR") {
        continue;
      }
      let cursor = i + 1;
      if (upperWord(tokens[cursor]) === "OR" && CONFLICT_MODIFIERS.has(upperWord(tokens[cursor + 1]))) {
        cursor += 2;
      }
      const nextCursor = readTableTarget(cursor, true);
      if (nextCursor > cursor) {
        i = nextCursor - 1;
      }
      continue;
    }
  }

  return { referenced, mutated, forbiddenSchemaRefs, forbiddenFunctionRefs };
}

export function extractReferencedTables(sql: string): string[] {
  if (typeof sql !== "string" || !sql.trim()) return [];
  const tokens = tokenizeSql(sql);
  return analyzeTableReferences(tokens).referenced;
}

export function extractMutatedTables(sql: string): string[] {
  if (typeof sql !== "string" || !sql.trim()) return [];
  const tokens = tokenizeSql(sql);
  return analyzeTableReferences(tokens).mutated;
}

export function validateUserSqlQuery(sql: string, mode: SqlValidationMode): ValidatedSqlQuery {
  if (typeof sql !== "string") {
    throw new LiveError("invalid", "SQL query must be a string.");
  }
  const trimmed = sql.trim();
  if (trimmed.length === 0) {
    throw new LiveError("invalid", "SQL query cannot be empty.");
  }
  if (trimmed.length > MAX_SQL_QUERY_LENGTH) {
    throw new LiveError(
      "payload_too_large",
      `SQL query exceeds maximum length of ${MAX_SQL_QUERY_LENGTH} characters.`,
      413,
    );
  }

  const rawTokens = tokenizeSql(trimmed);
  if (rawTokens.length === 0) {
    throw new LiveError("invalid", "SQL query cannot be empty.");
  }

  // Reject any multi-statement query (any semicolon before the final token or repeated semicolons)
  for (let i = 0; i < rawTokens.length; i++) {
    if (rawTokens[i]!.type === "semicolon") {
      if (i !== rawTokens.length - 1) {
        throw new LiveError("invalid", "Multi-statement SQL queries (';') are not allowed.");
      }
    }
  }

  // Strip optional single trailing semicolon so execution is strictly single-statement
  const lastToken = rawTokens[rawTokens.length - 1]!;
  const hasTrailingSemicolon = lastToken.type === "semicolon";
  const tokens = hasTrailingSemicolon ? rawTokens.slice(0, -1) : rawTokens;
  if (tokens.length === 0) {
    throw new LiveError("invalid", "SQL query cannot be empty.");
  }

  const cleanSql = hasTrailingSemicolon ? trimmed.slice(0, lastToken.start).trim() : trimmed;

  // Check leading keyword
  const firstToken = tokens[0]!;
  if (firstToken.type !== "word") {
    throw new LiveError("invalid", "SQL query must start with a valid SQL keyword.");
  }
  const firstWord = firstToken.value.toUpperCase();
  if (FORBIDDEN_LEADING_KEYWORDS.has(firstWord)) {
    throw new LiveError("invalid", `SQL statement ${JSON.stringify(firstWord)} is not allowed.`);
  }

  // Check forbidden DDL/admin keywords and unambiguous internal table prefixes anywhere
  for (const tok of tokens) {
    if (tok.type === "word") {
      const upper = tok.value.toUpperCase();
      if (FORBIDDEN_KEYWORDS.has(upper)) {
        throw new LiveError("invalid", `SQL keyword ${JSON.stringify(upper)} is not allowed in user queries.`);
      }
    }
    if (tok.type === "word" || tok.type === "ident") {
      const lower = tok.value.toLowerCase();
      for (const prefix of INTERNAL_TABLE_PREFIXES_ANYWHERE) {
        if (lower.startsWith(prefix)) {
          throw new LiveError(
            "forbidden",
            `Access to internal table or object ${JSON.stringify(tok.value)} is not allowed.`,
            403,
          );
        }
      }
    }
  }

  // Enforce mode rules (including main statement after WITH CTEs)
  const { mainKeywordIndex } = collectCteNames(tokens);
  const mainKeyword = upperWord(tokens[mainKeywordIndex]);

  if (mode === "read") {
    if (firstWord !== "SELECT" && firstWord !== "WITH") {
      throw new LiveError("invalid", `Read-only query must start with SELECT or WITH (got ${JSON.stringify(firstWord)}).`);
    }
    if (firstWord === "WITH" && mainKeyword !== "SELECT") {
      throw new LiveError(
        "invalid",
        `Read-only WITH query must execute a SELECT statement (got ${JSON.stringify(mainKeyword || "unknown")}).`,
      );
    }
    // Defense-in-depth: disallow top-level DML keywords in read mode
    let depth = 0;
    for (let i = 0; i < tokens.length; i++) {
      const tok = tokens[i]!;
      if (tok.type === "punct" && tok.value === "(") depth += 1;
      else if (tok.type === "punct" && tok.value === ")") depth = Math.max(0, depth - 1);
      else if (depth === 0 && tok.type === "word") {
        const upper = tok.value.toUpperCase();
        const isDml =
          upper === "INSERT" ||
          upper === "UPDATE" ||
          upper === "DELETE" ||
          (upper === "REPLACE" && upperWord(tokens[i + 1]) === "INTO");
        if (isDml) {
          throw new LiveError(
            "invalid",
            `Write keyword ${JSON.stringify(upper)} is not allowed in read-only queries.`,
          );
        }
      }
    }
  } else {
    if (!ALLOWED_WRITE_LEADING_KEYWORDS.has(firstWord)) {
      throw new LiveError(
        "invalid",
        `Unsupported SQL statement ${JSON.stringify(firstWord)} in db/mutate.`,
      );
    }
    if (firstWord === "WITH" && !ALLOWED_WRITE_LEADING_KEYWORDS.has(mainKeyword)) {
      throw new LiveError(
        "invalid",
        `Unsupported WITH statement target ${JSON.stringify(mainKeyword || "unknown")} in db/mutate.`,
      );
    }
  }

  const analysis = analyzeTableReferences(tokens);

  if (analysis.forbiddenSchemaRefs.length > 0) {
    throw new LiveError(
      "forbidden",
      `Access to non-main schema reference ${JSON.stringify(analysis.forbiddenSchemaRefs[0])} is not allowed.`,
      403,
    );
  }
  if (analysis.forbiddenFunctionRefs.length > 0) {
    throw new LiveError(
      "forbidden",
      `Access to internal SQLite function ${JSON.stringify(analysis.forbiddenFunctionRefs[0])} is not allowed.`,
      403,
    );
  }

  for (const table of analysis.referenced) {
    if (isInternalTableName(table)) {
      throw new LiveError(
        "forbidden",
        `Access to internal or reserved table ${JSON.stringify(table)} is not allowed.`,
        403,
      );
    }
  }

  return {
    sql: cleanSql,
    mode,
    tables: analysis.referenced,
    mutatedTables: analysis.mutated,
  };
}
