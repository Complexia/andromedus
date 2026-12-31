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
  kind?: string;
  refTable?: string;
  jsonSchema?: Record<string, unknown>;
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

export interface SchemaClusteredSpec {
  fields: string[];
  idIndex?: boolean;
}

export interface SchemaTableSpec {
  name: string;
  columns: SchemaColumnSpec[];
  indexes: SchemaIndexSpec[];
  searchIndexes?: SchemaSearchIndexSpec[];
  vectorIndexes?: SchemaVectorIndexSpec[];
  clustered?: SchemaClusteredSpec;
  partitionBy?: string;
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
  /**
   * Reconciled schema snapshot matching the actual SQLite table layout after
   * applying `statements` (e.g. preserving `prevTable.clustered` when an
   * unsupported in-place WITHOUT ROWID clustering change was skipped).
   */
  effectiveSnapshot: SchemaSnapshot;
}

export type SchemaCompatibilityLevel = "safe" | "requires_backfill" | "breaking";

export interface SchemaCompatibilityIssue {
  level: SchemaCompatibilityLevel;
  code:
    | "table_dropped"
    | "column_dropped"
    | "column_type_changed"
    | "column_tightened_not_null"
    | "column_added_requires_backfill"
    | "unique_index_added"
    | "index_dropped"
    | "index_changed"
    | "search_index_dropped"
    | "search_index_changed"
    | "vector_index_dropped"
    | "vector_dimensions_changed"
    | "vector_index_changed"
    | "clustered_changed"
    | "partition_changed";
  table: string;
  field?: string;
  index?: string;
  message: string;
}

export interface SchemaCompatibilityReport {
  level: SchemaCompatibilityLevel;
  safe: boolean;
  requiresBackfill: boolean;
  breaking: boolean;
  issues: SchemaCompatibilityIssue[];
}

export type VectorMetric = "cosine" | "dot" | "euclidean";

export type SqlValidationMode = "read" | "write";

export interface ValidatedSqlQuery {
  sql: string;
  mode: SqlValidationMode;
  tables: string[];
  mutatedTables: string[];
  hasReplaceCall: boolean;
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

const INTERNAL_TABLE_PREFIXES_ANYWHERE = ["_live_", "_cf_", "live_queue_", "live_workflow_", "sqlite_", "pragma_"] as const;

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
    const colsByLower = new Map<string, SchemaColumnSpec>();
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
      const colSpec: SchemaColumnSpec = {
        name: colName,
        sqlType: c.sqlType as SqlColumnType,
        optional: c.optional,
        nullable: c.nullable,
        ...(typeof c.kind === "string" && c.kind.length > 0 ? { kind: c.kind } : {}),
        ...(typeof c.refTable === "string" && c.refTable.length > 0 ? { refTable: c.refTable } : {}),
        ...(c.jsonSchema && typeof c.jsonSchema === "object" && !Array.isArray(c.jsonSchema)
          ? { jsonSchema: c.jsonSchema as Record<string, unknown> }
          : {}),
      };
      seenCols.set(colLower, colName);
      colsByLower.set(colLower, colSpec);
      columns.push(colSpec);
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
      if (t.searchIndexes.length > 4) {
        throw new LiveError("invalid", `Table ${JSON.stringify(tableName)} exceeds max search index limit (4).`);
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
      if (t.vectorIndexes.length > 4) {
        throw new LiveError("invalid", `Table ${JSON.stringify(tableName)} exceeds max vector index limit (4).`);
      }
      vectorIndexes = t.vectorIndexes.map((rawVi) => {
        if (!rawVi || typeof rawVi !== "object" || Array.isArray(rawVi)) {
          throw new LiveError("invalid", `Each vectorIndex in table ${JSON.stringify(tableName)} must be an object.`);
        }
        const vi = rawVi as Record<string, unknown>;
        const viName = validateIndexName(vi.name as string);
        const vectorField = resolveValidField(vi.vectorField, `Vector index "${tableName}.${viName}"`);
        if (
          typeof vi.dimensions !== "number" ||
          !Number.isInteger(vi.dimensions) ||
          vi.dimensions <= 0 ||
          vi.dimensions > 4096
        ) {
          throw new LiveError(
            "invalid",
            `Vector index "${tableName}.${viName}" requires an integer dimensions value between 1 and 4096.`,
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

    let clustered: SchemaClusteredSpec | undefined;
    if (t.clustered !== undefined) {
      if (!t.clustered || typeof t.clustered !== "object" || Array.isArray(t.clustered)) {
        throw new LiveError("invalid", `Table ${JSON.stringify(tableName)} clustered specification must be an object.`);
      }
      const rawClustered = t.clustered as Record<string, unknown>;
      if (!Array.isArray(rawClustered.fields) || rawClustered.fields.length === 0) {
        throw new LiveError(
          "invalid",
          `Table ${JSON.stringify(tableName)} clustered specification requires a non-empty fields array.`,
        );
      }
      if (rawClustered.idIndex !== undefined && typeof rawClustered.idIndex !== "boolean") {
        throw new LiveError(
          "invalid",
          `Table ${JSON.stringify(tableName)} clustered.idIndex must be a boolean if provided.`,
        );
      }
      if (searchIndexes && searchIndexes.length > 0) {
        throw new LiveError(
          "invalid",
          `Table ${JSON.stringify(tableName)} cannot combine clustered WITHOUT ROWID storage with searchIndexes (FTS5 requires rowid).`,
        );
      }
      const seenClusteredFields = new Set<string>();
      const clusteredFields: string[] = [];
      for (const rawField of rawClustered.fields) {
        const canonical = resolveValidField(rawField, `Clustered primary key on "${tableName}"`);
        const lower = canonical.toLowerCase();
        if (seenClusteredFields.has(lower)) {
          throw new LiveError(
            "invalid",
            `Duplicate field ${JSON.stringify(canonical)} in clustered specification for table ${JSON.stringify(tableName)}.`,
          );
        }
        if (canonical !== "_id" && canonical !== "_creationTime") {
          const colSpec = colsByLower.get(lower)!;
          if (colSpec.optional || colSpec.nullable) {
            throw new LiveError(
              "invalid",
              `Clustered primary key column "${tableName}.${canonical}" must be required and non-nullable.`,
            );
          }
          if (colSpec.sqlType === "JSON") {
            throw new LiveError(
              "invalid",
              `Clustered primary key column "${tableName}.${canonical}" must be a scalar (non-JSON) column.`,
            );
          }
        }
        seenClusteredFields.add(lower);
        clusteredFields.push(canonical);
      }
      clustered = {
        fields: clusteredFields,
        ...(rawClustered.idIndex !== undefined ? { idIndex: rawClustered.idIndex } : {}),
      };
    }

    let partitionBy: string | undefined;
    if (t.partitionBy !== undefined) {
      if (typeof t.partitionBy !== "string" || t.partitionBy.length === 0) {
        throw new LiveError(
          "invalid",
          `Table ${JSON.stringify(tableName)} partitionBy must be a non-empty column name.`,
        );
      }
      const colSpec = colsByLower.get(t.partitionBy.toLowerCase());
      if (!colSpec) {
        throw new LiveError(
          "invalid",
          `Table ${JSON.stringify(tableName)} partitionBy references unknown column ${JSON.stringify(t.partitionBy)}.`,
        );
      }
      if (colSpec.optional || colSpec.nullable) {
        throw new LiveError(
          "invalid",
          `Table ${JSON.stringify(tableName)} partitionBy column ${JSON.stringify(colSpec.name)} must be required and non-nullable.`,
        );
      }
      if (colSpec.sqlType === "JSON") {
        throw new LiveError(
          "invalid",
          `Table ${JSON.stringify(tableName)} partitionBy column ${JSON.stringify(colSpec.name)} must be a scalar (non-JSON) column.`,
        );
      }
      partitionBy = colSpec.name;
    }

    tables.push({
      name: tableName,
      columns,
      indexes,
      ...(searchIndexes ? { searchIndexes } : {}),
      ...(vectorIndexes ? { vectorIndexes } : {}),
      ...(clustered ? { clustered } : {}),
      ...(partitionBy !== undefined ? { partitionBy } : {}),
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

function compileFilterIndexDdl(
  tableName: string,
  kind: "search" | "vector",
  indexName: string,
  filterFields: readonly string[] | undefined,
): string | null {
  if (!filterFields || filterFields.length === 0) return null;
  const idxIdent = quoteIdent(`idx_${tableName}_${kind}_${indexName}_filter`);
  const colsSql = filterFields.map((f) => quoteIdent(f)).join(", ");
  return `CREATE INDEX IF NOT EXISTS ${idxIdent} ON ${quoteIdent(tableName)} (${colsSql})`;
}

export function ftsTableName(tableName: string, indexName: string): string {
  const safeTable = validateTableName(tableName);
  const safeIndex = validateIndexName(indexName);
  return `_live_fts_${safeTable}_${safeIndex}`;
}

export function buildFtsStatementsForTable(table: SchemaTableSpec): string[] {
  const safeTable = validateTableName(table.name);
  const searchIndexes = table.searchIndexes ?? [];
  if (searchIndexes.length === 0) return [];
  if (table.clustered) {
    throw new LiveError(
      "invalid",
      `Table ${JSON.stringify(safeTable)} cannot build FTS5 search indexes on a clustered WITHOUT ROWID table.`,
    );
  }
  const statements: string[] = [];
  const tableIdent = quoteIdent(safeTable);

  for (const si of searchIndexes) {
    const ftsName = ftsTableName(safeTable, si.name);
    const ftsIdent = quoteIdent(ftsName);
    const fieldIdent = quoteIdent(si.searchField);
    const aiTrigger = quoteIdent(`${ftsName}_ai`);
    const adTrigger = quoteIdent(`${ftsName}_ad`);
    const auTrigger = quoteIdent(`${ftsName}_au`);

    statements.push(
      `CREATE VIRTUAL TABLE IF NOT EXISTS ${ftsIdent} USING fts5(${fieldIdent}, content=${tableIdent}, content_rowid="rowid")`,
    );
    statements.push(
      `CREATE TRIGGER IF NOT EXISTS ${aiTrigger} AFTER INSERT ON ${tableIdent} BEGIN INSERT INTO ${ftsIdent}(rowid, ${fieldIdent}) VALUES (new.rowid, COALESCE(new.${fieldIdent}, '')); END`,
    );
    statements.push(
      `CREATE TRIGGER IF NOT EXISTS ${adTrigger} AFTER DELETE ON ${tableIdent} BEGIN INSERT INTO ${ftsIdent}(${ftsIdent}, rowid, ${fieldIdent}) VALUES('delete', old.rowid, COALESCE(old.${fieldIdent}, '')); END`,
    );
    statements.push(
      `CREATE TRIGGER IF NOT EXISTS ${auTrigger} AFTER UPDATE ON ${tableIdent} WHEN old.rowid IS NOT new.rowid OR old.${fieldIdent} IS NOT new.${fieldIdent} BEGIN INSERT INTO ${ftsIdent}(${ftsIdent}, rowid, ${fieldIdent}) VALUES('delete', old.rowid, COALESCE(old.${fieldIdent}, '')); INSERT INTO ${ftsIdent}(rowid, ${fieldIdent}) VALUES (new.rowid, COALESCE(new.${fieldIdent}, '')); END`,
    );
    statements.push(`INSERT INTO ${ftsIdent}(${ftsIdent}) VALUES('rebuild')`);
  }

  return statements;
}

function getClusteredPrimaryKeyFields(clustered: SchemaClusteredSpec): string[] {
  const pkFields = [...clustered.fields];
  if (!pkFields.some((f) => f.toLowerCase() === "_id")) {
    pkFields.push("_id");
  }
  return pkFields;
}

function isIndexRedundantWithClusteredPk(index: SchemaIndexSpec, pkFields: readonly string[]): boolean {
  if (index.fields.length === 0 || index.fields.length > pkFields.length) {
    return false;
  }
  for (let i = 0; i < index.fields.length; i++) {
    if (index.fields[i]!.toLowerCase() !== pkFields[i]!.toLowerCase()) {
      return false;
    }
  }
  if (index.unique) {
    return index.fields.length === pkFields.length;
  }
  return true;
}

function shouldEmitClusteredIdIndex(clustered: SchemaClusteredSpec, pkFields: readonly string[]): boolean {
  if (clustered.idIndex === false) return false;
  if (pkFields.length === 1 && pkFields[0]!.toLowerCase() === "_id") return false;
  return true;
}

function compileClusteredIdIndexDdl(tableName: string): string {
  const idxIdent = quoteIdent(`idx_${tableName}__id`);
  return `CREATE UNIQUE INDEX IF NOT EXISTS ${idxIdent} ON ${quoteIdent(tableName)} ("_id")`;
}

function clusteredSpecsMatch(
  a: SchemaClusteredSpec | undefined,
  b: SchemaClusteredSpec | undefined,
): boolean {
  if (!a && !b) return true;
  if (!a || !b) return false;
  if ((a.idIndex !== false) !== (b.idIndex !== false)) return false;
  return stringListsMatch(a.fields, b.fields);
}

function compileCreateTableDdl(table: SchemaTableSpec): string {
  if (table.clustered) {
    const pkFields = getClusteredPrimaryKeyFields(table.clustered);
    const colDefs: string[] = [
      `"_id" TEXT NOT NULL`,
      `"_creationTime" REAL NOT NULL`,
    ];
    for (const col of table.columns) {
      const typeSql = sqliteColumnType(col.sqlType);
      const notNullSql = col.optional || col.nullable ? "" : " NOT NULL";
      colDefs.push(`${quoteIdent(col.name)} ${typeSql}${notNullSql}`);
    }
    const pkSql = pkFields.map((f) => quoteIdent(f)).join(", ");
    colDefs.push(`PRIMARY KEY (${pkSql})`);
    return `CREATE TABLE IF NOT EXISTS ${quoteIdent(table.name)} (${colDefs.join(", ")}) WITHOUT ROWID`;
  }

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

function stringListsMatch(a: readonly string[] | undefined, b: readonly string[] | undefined): boolean {
  const aList = a ?? [];
  const bList = b ?? [];
  if (aList.length !== bList.length) return false;
  for (let i = 0; i < aList.length; i++) {
    if (aList[i]!.toLowerCase() !== bList[i]!.toLowerCase()) return false;
  }
  return true;
}

export function validateSchemaCompatibility(
  previous: SchemaSnapshot | SchemaSnapshotInput | null,
  nextInput: SchemaSnapshot | SchemaSnapshotInput,
): SchemaCompatibilityReport {
  const prev = previous ? normalizeSchemaSnapshot(previous) : null;
  const next = normalizeSchemaSnapshot(nextInput);

  if (!prev) {
    return {
      level: "safe",
      safe: true,
      requiresBackfill: false,
      breaking: false,
      issues: [],
    };
  }

  const issues: SchemaCompatibilityIssue[] = [];
  const prevTables = new Map<string, SchemaTableSpec>();
  for (const t of prev.tables) {
    prevTables.set(t.name.toLowerCase(), t);
  }
  const nextTableKeys = new Set<string>(next.tables.map((t) => t.name.toLowerCase()));

  // Dropped tables -> breaking
  for (const prevTable of prev.tables) {
    if (!nextTableKeys.has(prevTable.name.toLowerCase())) {
      issues.push({
        level: "breaking",
        code: "table_dropped",
        table: prevTable.name,
        message: `Table "${prevTable.name}" was removed from the schema.`,
      });
    }
  }

  for (const table of next.tables) {
    const prevTable = prevTables.get(table.name.toLowerCase());
    if (!prevTable) {
      // Brand-new table is always additive / safe
      continue;
    }

    if (!clusteredSpecsMatch(prevTable.clustered, table.clustered)) {
      issues.push({
        level: "breaking",
        code: "clustered_changed",
        table: table.name,
        message: `Table "${table.name}" changed clustered primary key configuration; modifying WITHOUT ROWID clustering requires recreating the table.`,
      });
    }

    if (prevTable.partitionBy?.toLowerCase() !== table.partitionBy?.toLowerCase()) {
      issues.push({
        level: "breaking",
        code: "partition_changed",
        table: table.name,
        ...(table.partitionBy
          ? { field: table.partitionBy }
          : prevTable.partitionBy
            ? { field: prevTable.partitionBy }
            : {}),
        message: `Table "${table.name}" changed partitionBy from ${prevTable.partitionBy ? `"${prevTable.partitionBy}"` : "none"} to ${table.partitionBy ? `"${table.partitionBy}"` : "none"}.`,
      });
    }

    const prevCols = new Map<string, SchemaColumnSpec>();
    for (const col of prevTable.columns) prevCols.set(col.name.toLowerCase(), col);
    const nextCols = new Map<string, SchemaColumnSpec>();
    for (const col of table.columns) nextCols.set(col.name.toLowerCase(), col);

    // Dropped columns -> breaking
    for (const prevCol of prevTable.columns) {
      if (!nextCols.has(prevCol.name.toLowerCase())) {
        issues.push({
          level: "breaking",
          code: "column_dropped",
          table: table.name,
          field: prevCol.name,
          message: `Column "${table.name}.${prevCol.name}" was removed.`,
        });
      }
    }

    // Added or modified columns
    for (const nextCol of table.columns) {
      const prevCol = prevCols.get(nextCol.name.toLowerCase());
      if (!prevCol) {
        if (!nextCol.optional && !nextCol.nullable) {
          issues.push({
            level: "requires_backfill",
            code: "column_added_requires_backfill",
            table: table.name,
            field: nextCol.name,
            message: `Required column "${table.name}.${nextCol.name}" added to existing table; existing rows will be backfilled with a safe default.`,
          });
        }
        continue;
      }

      if (prevCol.sqlType !== nextCol.sqlType) {
        issues.push({
          level: "breaking",
          code: "column_type_changed",
          table: table.name,
          field: nextCol.name,
          message: `Column "${table.name}.${nextCol.name}" changed type from ${prevCol.sqlType} to ${nextCol.sqlType}.`,
        });
        continue;
      }

      const prevNullable = prevCol.optional || prevCol.nullable;
      const nextNullable = nextCol.optional || nextCol.nullable;
      if (prevNullable && !nextNullable) {
        issues.push({
          level: "breaking",
          code: "column_tightened_not_null",
          table: table.name,
          field: nextCol.name,
          message: `Column "${table.name}.${nextCol.name}" tightened from optional/nullable to required non-nullable.`,
        });
      }
    }

    // Indexes
    const prevIndexes = new Map<string, SchemaIndexSpec>();
    for (const idx of prevTable.indexes) prevIndexes.set(idx.name.toLowerCase(), idx);
    const nextIndexes = new Map<string, SchemaIndexSpec>();
    for (const idx of table.indexes) nextIndexes.set(idx.name.toLowerCase(), idx);

    for (const prevIdx of prevTable.indexes) {
      if (!nextIndexes.has(prevIdx.name.toLowerCase())) {
        issues.push({
          level: "breaking",
          code: "index_dropped",
          table: table.name,
          index: prevIdx.name,
          message: `Index "${table.name}.${prevIdx.name}" was removed.`,
        });
      }
    }

    for (const nextIdx of table.indexes) {
      const prevIdx = prevIndexes.get(nextIdx.name.toLowerCase());
      if (!prevIdx) {
        if (nextIdx.unique) {
          issues.push({
            level: "breaking",
            code: "unique_index_added",
            table: table.name,
            index: nextIdx.name,
            message: `New unique index "${table.name}.${nextIdx.name}" added to existing table may fail if duplicate values exist.`,
          });
        }
      } else if (!indexesMatch(prevIdx, nextIdx)) {
        issues.push({
          level: "breaking",
          code: "index_changed",
          table: table.name,
          index: nextIdx.name,
          message: `Index "${table.name}.${nextIdx.name}" definition changed.`,
        });
      }
    }

    // Search indexes (additive is safe; changing searchField or removing is breaking)
    const prevSearch = new Map<string, SchemaSearchIndexSpec>();
    for (const si of prevTable.searchIndexes ?? []) prevSearch.set(si.name.toLowerCase(), si);
    const nextSearch = new Map<string, SchemaSearchIndexSpec>();
    for (const si of table.searchIndexes ?? []) nextSearch.set(si.name.toLowerCase(), si);

    for (const prevSi of prevTable.searchIndexes ?? []) {
      if (!nextSearch.has(prevSi.name.toLowerCase())) {
        issues.push({
          level: "breaking",
          code: "search_index_dropped",
          table: table.name,
          index: prevSi.name,
          message: `Search index "${table.name}.${prevSi.name}" was removed.`,
        });
      }
    }

    for (const nextSi of table.searchIndexes ?? []) {
      const prevSi = prevSearch.get(nextSi.name.toLowerCase());
      if (prevSi && prevSi.searchField.toLowerCase() !== nextSi.searchField.toLowerCase()) {
        issues.push({
          level: "breaking",
          code: "search_index_changed",
          table: table.name,
          index: nextSi.name,
          message: `Search index "${table.name}.${nextSi.name}" changed searchField from "${prevSi.searchField}" to "${nextSi.searchField}".`,
        });
      }
    }

    // Vector indexes (additive is safe; changing dimensions or vectorField or removing is breaking)
    const prevVector = new Map<string, SchemaVectorIndexSpec>();
    for (const vi of prevTable.vectorIndexes ?? []) prevVector.set(vi.name.toLowerCase(), vi);
    const nextVector = new Map<string, SchemaVectorIndexSpec>();
    for (const vi of table.vectorIndexes ?? []) nextVector.set(vi.name.toLowerCase(), vi);

    for (const prevVi of prevTable.vectorIndexes ?? []) {
      if (!nextVector.has(prevVi.name.toLowerCase())) {
        issues.push({
          level: "breaking",
          code: "vector_index_dropped",
          table: table.name,
          index: prevVi.name,
          message: `Vector index "${table.name}.${prevVi.name}" was removed.`,
        });
      }
    }

    for (const nextVi of table.vectorIndexes ?? []) {
      const prevVi = prevVector.get(nextVi.name.toLowerCase());
      if (!prevVi) continue;
      if (prevVi.dimensions !== nextVi.dimensions) {
        issues.push({
          level: "breaking",
          code: "vector_dimensions_changed",
          table: table.name,
          index: nextVi.name,
          message: `Vector index "${table.name}.${nextVi.name}" changed dimensions from ${prevVi.dimensions} to ${nextVi.dimensions}.`,
        });
      } else if (prevVi.vectorField.toLowerCase() !== nextVi.vectorField.toLowerCase()) {
        issues.push({
          level: "breaking",
          code: "vector_index_changed",
          table: table.name,
          index: nextVi.name,
          message: `Vector index "${table.name}.${nextVi.name}" changed vectorField from "${prevVi.vectorField}" to "${nextVi.vectorField}".`,
        });
      }
    }
  }

  const breaking = issues.some((i) => i.level === "breaking");
  const requiresBackfill = issues.some((i) => i.level === "requires_backfill");
  const level: SchemaCompatibilityLevel = breaking ? "breaking" : requiresBackfill ? "requires_backfill" : "safe";

  return {
    level,
    safe: !breaking,
    requiresBackfill,
    breaking,
    issues,
  };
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
  const effectiveTables: SchemaTableSpec[] = [];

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
      const pkFields = table.clustered ? getClusteredPrimaryKeyFields(table.clustered) : null;
      if (table.clustered && pkFields && shouldEmitClusteredIdIndex(table.clustered, pkFields)) {
        statements.push(compileClusteredIdIndexDdl(table.name));
      }
      for (const idx of table.indexes) {
        if (pkFields && isIndexRedundantWithClusteredPk(idx, pkFields)) {
          continue;
        }
        statements.push(compileIndexDdl(table.name, idx));
      }
      for (const si of table.searchIndexes ?? []) {
        const filterDdl = compileFilterIndexDdl(table.name, "search", si.name, si.filterFields);
        if (filterDdl) statements.push(filterDdl);
      }
      for (const vi of table.vectorIndexes ?? []) {
        const filterDdl = compileFilterIndexDdl(table.name, "vector", vi.name, vi.filterFields);
        if (filterDdl) statements.push(filterDdl);
      }
      effectiveTables.push(table);
      continue;
    }

    const clusteredChanged = !clusteredSpecsMatch(prevTable.clustered, table.clustered);
    if (clusteredChanged) {
      destructiveChanges.push(
        `Table "${table.name}" changed clustered primary key configuration; existing table layout was preserved (in-place WITHOUT ROWID migration is not supported).`,
      );
    }
    const effectiveClustered = clusteredChanged ? prevTable.clustered : table.clustered;

    const partitionChanged = prevTable.partitionBy?.toLowerCase() !== table.partitionBy?.toLowerCase();
    if (partitionChanged) {
      destructiveChanges.push(
        `Table "${table.name}" changed partitionBy from ${prevTable.partitionBy ? `"${prevTable.partitionBy}"` : "none"} to ${table.partitionBy ? `"${table.partitionBy}"` : "none"}; in-place repartitioning is not supported.`,
      );
    }
    const effectivePartitionBy = partitionChanged ? prevTable.partitionBy : table.partitionBy;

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

    const effectiveColumns: SchemaColumnSpec[] = [];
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
        effectiveColumns.push(nextCol);
        continue;
      }

      if (prevCol.sqlType !== nextCol.sqlType) {
        destructiveChanges.push(
          `Column "${table.name}.${nextCol.name}" changed type from ${prevCol.sqlType} to ${nextCol.sqlType}; in-place column type migration is not supported.`,
        );
        effectiveColumns.push({ ...nextCol, sqlType: prevCol.sqlType });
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
      effectiveColumns.push(nextCol);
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

    const existingPkFields = effectiveClustered ? getClusteredPrimaryKeyFields(effectiveClustered) : null;
    const effectiveIndexes: SchemaIndexSpec[] = [];

    for (const nextIdx of table.indexes) {
      const prevIdx = prevIndexes.get(nextIdx.name.toLowerCase());
      if (!prevIdx) {
        if (existingPkFields && isIndexRedundantWithClusteredPk(nextIdx, existingPkFields)) {
          effectiveIndexes.push(nextIdx);
          continue;
        }
        statements.push(compileIndexDdl(table.name, nextIdx));
        effectiveIndexes.push(nextIdx);
      } else if (!indexesMatch(prevIdx, nextIdx)) {
        destructiveChanges.push(
          `Index "${table.name}.${nextIdx.name}" definition changed; existing index was preserved (in-place index modification is not supported).`,
        );
        effectiveIndexes.push(prevIdx);
      } else {
        effectiveIndexes.push(nextIdx);
      }
    }

    // Search index filter indexes (skip if table remained clustered WITHOUT ROWID)
    const effectiveSearchIndexes = effectiveClustered ? prevTable.searchIndexes : table.searchIndexes;
    if (effectiveClustered && table.searchIndexes && table.searchIndexes.length > 0) {
      warnings.push(
        `Table "${table.name}" preserved WITHOUT ROWID clustered layout; declared searchIndexes were skipped (FTS5 requires rowid).`,
      );
    } else {
      const prevSearch = new Map<string, SchemaSearchIndexSpec>();
      for (const si of prevTable.searchIndexes ?? []) prevSearch.set(si.name.toLowerCase(), si);
      for (const nextSi of table.searchIndexes ?? []) {
        const prevSi = prevSearch.get(nextSi.name.toLowerCase());
        if (!prevSi || !stringListsMatch(prevSi.filterFields, nextSi.filterFields)) {
          const filterDdl = compileFilterIndexDdl(table.name, "search", nextSi.name, nextSi.filterFields);
          if (filterDdl) statements.push(filterDdl);
        }
      }
    }

    // Vector index filter indexes
    const prevVector = new Map<string, SchemaVectorIndexSpec>();
    for (const vi of prevTable.vectorIndexes ?? []) prevVector.set(vi.name.toLowerCase(), vi);
    for (const nextVi of table.vectorIndexes ?? []) {
      const prevVi = prevVector.get(nextVi.name.toLowerCase());
      if (!prevVi || !stringListsMatch(prevVi.filterFields, nextVi.filterFields)) {
        const filterDdl = compileFilterIndexDdl(table.name, "vector", nextVi.name, nextVi.filterFields);
        if (filterDdl) statements.push(filterDdl);
      }
    }

    effectiveTables.push({
      name: table.name,
      columns: effectiveColumns,
      indexes: effectiveIndexes,
      ...(effectiveSearchIndexes ? { searchIndexes: effectiveSearchIndexes } : {}),
      ...(table.vectorIndexes ? { vectorIndexes: table.vectorIndexes } : {}),
      ...(effectiveClustered ? { clustered: effectiveClustered } : {}),
      ...(effectivePartitionBy !== undefined ? { partitionBy: effectivePartitionBy } : {}),
    });
  }

  return {
    statements,
    warnings,
    destructiveChanges,
    tables: next.tables.map((t) => t.name),
    effectiveSnapshot: {
      version: next.version,
      tables: effectiveTables,
    },
  };
}

// ---------------------------------------------------------------------------
// Vector Similarity, Binary Vector BLOB Helpers & Full-Text Fallback Scoring
// ---------------------------------------------------------------------------

/**
 * Returns a zero-copy `Float32Array` view over a SQLite vector BLOB (`Uint8Array`
 * from bun:sqlite or `ArrayBuffer` from Cloudflare DO SQLite). Copies into an
 * aligned buffer only when `byteOffset % 4 !== 0`.
 */
export function blobToFloat32Array(raw: unknown): Float32Array | null {
  let bytes: Uint8Array;
  if (raw instanceof Uint8Array) {
    bytes = raw;
  } else if (raw instanceof ArrayBuffer) {
    bytes = new Uint8Array(raw);
  } else if (ArrayBuffer.isView(raw)) {
    bytes = new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength);
  } else {
    return null;
  }
  if (bytes.byteLength === 0 || (bytes.byteLength & 3) !== 0) {
    return null;
  }
  if ((bytes.byteOffset & 3) === 0) {
    return new Float32Array(bytes.buffer, bytes.byteOffset, bytes.byteLength >>> 2);
  }
  const aligned = new Uint8Array(bytes.byteLength);
  aligned.set(bytes);
  return new Float32Array(aligned.buffer);
}

/**
 * Decodes a binary Float32 vector BLOB (`Uint8Array` or `ArrayBuffer`) into a
 * plain JavaScript `number[]`, returning `null` if malformed or containing non-finite floats.
 */
export function decodeVectorBlob(raw: Uint8Array | ArrayBuffer): number[] | null {
  const floats = blobToFloat32Array(raw);
  if (!floats) return null;
  const out = new Array<number>(floats.length);
  for (let i = 0; i < floats.length; i++) {
    const v = floats[i]!;
    if (!Number.isFinite(v)) return null;
    out[i] = v;
  }
  return out;
}

export function computeVectorSimilarity(
  a: ArrayLike<number>,
  b: ArrayLike<number>,
  metric: VectorMetric = "cosine",
): number {
  if (a.length !== b.length) {
    throw new LiveError("invalid", `Vector length mismatch (${a.length} vs ${b.length}).`);
  }
  if (a.length === 0) return 0;

  if (metric === "dot") {
    let dot = 0;
    for (let i = 0; i < a.length; i++) {
      dot += a[i]! * b[i]!;
    }
    return dot;
  }

  if (metric === "euclidean") {
    let sumSq = 0;
    for (let i = 0; i < a.length; i++) {
      const d = a[i]! - b[i]!;
      sumSq += d * d;
    }
    return 1 / (1 + Math.sqrt(sumSq));
  }

  // Default: cosine similarity
  let dot = 0;
  let normA = 0;
  let normB = 0;
  for (let i = 0; i < a.length; i++) {
    const ai = a[i]!;
    const bi = b[i]!;
    dot += ai * bi;
    normA += ai * ai;
    normB += bi * bi;
  }
  if (normA === 0 || normB === 0) return 0;
  return dot / (Math.sqrt(normA) * Math.sqrt(normB));
}

function tokenizeSearchText(input: string): string[] {
  return input
    .toLowerCase()
    .split(/[^a-z0-9_]+/)
    .filter((tok) => tok.length > 0);
}

export function rankFullTextRows<T extends Record<string, unknown>>(
  rows: readonly T[],
  searchField: string,
  query: string,
  limit = 20,
): Array<T & { _score: number }> {
  const queryTokens = Array.from(new Set(tokenizeSearchText(query))).slice(0, 32);
  if (queryTokens.length === 0 || rows.length === 0) return [];
  const normalizedQuery = query.trim().toLowerCase();
  const cappedLimit = Math.max(1, Math.floor(limit));

  // Pre-tokenize docs and compute document frequencies for IDF weighting
  const docFreq = new Map<string, number>();
  const tokenizedDocs: Array<{ row: T; rawLower: string; tokens: string[]; tokenCounts: Map<string, number> }> = [];

  for (const row of rows) {
    const rawVal = row[searchField];
    const rawLower = typeof rawVal === "string" ? rawVal.toLowerCase() : rawVal == null ? "" : String(rawVal).toLowerCase();
    const tokens = tokenizeSearchText(rawLower);
    const tokenCounts = new Map<string, number>();
    for (const tok of tokens) {
      tokenCounts.set(tok, (tokenCounts.get(tok) ?? 0) + 1);
    }
    for (const qt of queryTokens) {
      let matched = tokenCounts.has(qt);
      if (!matched) {
        for (const dt of tokenCounts.keys()) {
          if (dt.startsWith(qt)) {
            matched = true;
            break;
          }
        }
      }
      if (matched) {
        docFreq.set(qt, (docFreq.get(qt) ?? 0) + 1);
      }
    }
    tokenizedDocs.push({ row, rawLower, tokens, tokenCounts });
  }

  const totalDocs = rows.length;
  const scored: Array<T & { _score: number }> = [];

  for (const doc of tokenizedDocs) {
    let score = 0;
    let matchedTerms = 0;

    for (const qt of queryTokens) {
      const df = docFreq.get(qt) ?? 0;
      const idf = Math.log(1 + (totalDocs + 1) / (df + 1));
      const exactCount = doc.tokenCounts.get(qt) ?? 0;
      if (exactCount > 0) {
        matchedTerms += 1;
        // Diminishing-returns TF * IDF
        score += (1 + Math.log(exactCount)) * idf;
      } else {
        // Prefix / substring fallback match with lower weight
        let prefixCount = 0;
        for (const [dt, c] of doc.tokenCounts.entries()) {
          if (dt.startsWith(qt)) {
            prefixCount += c;
          }
        }
        if (prefixCount > 0) {
          matchedTerms += 1;
          score += 0.6 * (1 + Math.log(prefixCount)) * idf;
        } else if (doc.rawLower.includes(qt)) {
          matchedTerms += 1;
          score += 0.35 * idf;
        }
      }
    }

    if (score <= 0) continue;

    // Bonus for matching all query terms and exact phrase occurrence
    if (queryTokens.length > 1) {
      score *= 1 + 0.5 * (matchedTerms / queryTokens.length);
      if (normalizedQuery.length > 0 && doc.rawLower.includes(normalizedQuery)) {
        score *= 1.35;
      }
    }

    // Mild length normalization so concise relevant matches rank higher
    const lengthNorm = 1 + Math.log(1 + doc.tokens.length / 25);
    const finalScore = Number((score / lengthNorm).toFixed(6));
    scored.push({ ...doc.row, _score: finalScore });
  }

  scored.sort((a, b) => {
    if (b._score !== a._score) return b._score - a._score;
    const aTime = typeof a._creationTime === "number" ? a._creationTime : 0;
    const bTime = typeof b._creationTime === "number" ? b._creationTime : 0;
    if (bTime !== aTime) return bTime - aTime;
    return String(a._id ?? "").localeCompare(String(b._id ?? ""));
  });

  return scored.slice(0, cappedLimit);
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
  "RECURSIVE",
]);

const FORBIDDEN_SQL_FUNCTIONS = new Set([
  "randomblob",
  "zeroblob",
  "load_extension",
  "fts3_tokenizer",
  "printf",
  "format",
]);

const MAX_SQL_PAREN_DEPTH = 16;
const MAX_SQL_CONCAT_OPS = 16;
const MAX_SQL_TABLE_SOURCES = 6;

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
  "OUTER",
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
  "BY",
  "NOT",
]);

const JOIN_MODIFIER_WORDS = new Set(["NATURAL", "LEFT", "RIGHT", "FULL", "OUTER", "INNER", "CROSS"]);
const ON_STOP_WORDS = new Set([
  "WHERE",
  "JOIN",
  "INNER",
  "LEFT",
  "RIGHT",
  "FULL",
  "OUTER",
  "CROSS",
  "NATURAL",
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
]);

function isNameToken(tok: SqlToken | undefined): tok is SqlToken {
  return Boolean(tok && (tok.type === "word" || tok.type === "ident"));
}

function upperWord(tok: SqlToken | undefined): string {
  return tok && tok.type === "word" ? tok.value.toUpperCase() : "";
}

interface CteDefinitionRange {
  nameLower: string;
  bodyEnd: number;
}

function collectCteNames(tokens: SqlToken[]): {
  cteNames: Set<string>;
  ctes: CteDefinitionRange[];
  mainKeywordIndex: number;
} {
  const cteNames = new Set<string>();
  const ctes: CteDefinitionRange[] = [];
  if (upperWord(tokens[0]) !== "WITH") {
    return { cteNames, ctes, mainKeywordIndex: 0 };
  }

  let i = 1;
  if (upperWord(tokens[i]) === "RECURSIVE") {
    i += 1;
  }

  while (i < tokens.length) {
    const nameTok = tokens[i];
    if (!isNameToken(nameTok)) break;
    const nameLower = nameTok.value.toLowerCase();
    cteNames.add(nameLower);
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

    // In non-recursive SQLite WITH queries, a CTE is only in scope AFTER its own body closes.
    ctes.push({ nameLower, bodyEnd: i });

    if (tokens[i]?.type === "punct" && tokens[i]!.value === ",") {
      i += 1;
      continue;
    }
    break;
  }

  return { cteNames, ctes, mainKeywordIndex: i };
}

interface ExtractedTablesInfo {
  referenced: string[];
  readTables: string[];
  mutated: string[];
  forbiddenSchemaRefs: string[];
  forbiddenFunctionRefs: string[];
  tableSourceCount: number;
}

function analyzeTableReferences(tokens: SqlToken[]): ExtractedTablesInfo {
  const { ctes } = collectCteNames(tokens);
  const referenced: string[] = [];
  const referencedSeen = new Set<string>();
  const readTables: string[] = [];
  const readTablesSeen = new Set<string>();
  const mutated: string[] = [];
  const mutatedSeen = new Set<string>();
  const forbiddenSchemaRefs: string[] = [];
  const forbiddenFunctionRefs: string[] = [];
  let tableSourceCount = 0;

  const isVisibleCte = (lower: string, tokenIdx: number): boolean => {
    // Never let a CTE shadow an internal/reserved table name.
    if (isInternalTableName(lower)) return false;
    for (let c = 0; c < ctes.length; c++) {
      const cte = ctes[c]!;
      if (cte.nameLower === lower && tokenIdx >= cte.bodyEnd) {
        return true;
      }
    }
    return false;
  };

  const addRef = (name: string, isWrite: boolean, isSchemaQualified = false, tokenIdx = 0) => {
    const lower = name.toLowerCase();
    if (!isWrite && !isSchemaQualified && isVisibleCte(lower, tokenIdx)) return;
    if (!referencedSeen.has(lower)) {
      referencedSeen.add(lower);
      referenced.push(name);
    }
    if (isWrite) {
      if (!mutatedSeen.has(lower)) {
        mutatedSeen.add(lower);
        mutated.push(name);
      }
    } else if (!readTablesSeen.has(lower)) {
      readTablesSeen.add(lower);
      readTables.push(name);
    }
  };

  const findMatchingCloseParen = (openIdx: number, limit: number): number => {
    let depth = 1;
    let cursor = openIdx + 1;
    while (cursor < limit && depth > 0) {
      const t = tokens[cursor]!;
      if (t.type === "punct" && t.value === "(") depth += 1;
      else if (t.type === "punct" && t.value === ")") {
        depth -= 1;
        if (depth === 0) return cursor;
      }
      cursor += 1;
    }
    return limit;
  };

  const skipOptionalAlias = (idx: number, limit: number): number => {
    let cursor = idx;
    if (cursor >= limit) return cursor;
    if (upperWord(tokens[cursor]) === "AS" && cursor + 1 < limit && isNameToken(tokens[cursor + 1])) {
      cursor += 2;
    } else {
      const next = tokens[cursor];
      if (next && next.type === "ident") {
        cursor += 1;
      } else if (next && next.type === "word" && !CLAUSE_STOP_WORDS.has(next.value.toUpperCase())) {
        cursor += 1;
      }
    }
    return cursor;
  };

  const skipIndexHint = (idx: number, limit: number): number => {
    if (idx >= limit) return idx;
    const w0 = upperWord(tokens[idx]);
    if (w0 === "NOT" && idx + 1 < limit && upperWord(tokens[idx + 1]) === "INDEXED") {
      return idx + 2;
    }
    if (
      w0 === "INDEXED" &&
      idx + 2 < limit &&
      upperWord(tokens[idx + 1]) === "BY" &&
      isNameToken(tokens[idx + 2])
    ) {
      return idx + 3;
    }
    return idx;
  };

  const skipAliasAndIndexHint = (idx: number, limit: number): number => {
    let cursor = skipOptionalAlias(idx, limit);
    cursor = skipIndexHint(cursor, limit);
    return cursor;
  };

  const consumeJoinOperator = (idx: number, limit: number): number => {
    let cursor = idx;
    while (cursor < limit && JOIN_MODIFIER_WORDS.has(upperWord(tokens[cursor]))) {
      cursor += 1;
    }
    if (cursor < limit && upperWord(tokens[cursor]) === "JOIN") {
      return cursor + 1;
    }
    return idx;
  };

  /**
   * Parses a single write target (`[schema.]table`) starting at `idx`.
   */
  const readWriteTarget = (idx: number, limit: number): number => {
    if (idx >= limit) return idx;
    const tok = tokens[idx];
    if (!isNameToken(tok)) return idx;

    if (
      idx + 2 < limit &&
      tokens[idx + 1]?.type === "punct" &&
      tokens[idx + 1]!.value === "." &&
      isNameToken(tokens[idx + 2])
    ) {
      const schemaName = tok.value;
      const tableName = tokens[idx + 2]!.value;
      if (schemaName.toLowerCase() !== "main") {
        forbiddenSchemaRefs.push(`${schemaName}.${tableName}`);
      }
      addRef(tableName, true, true, idx + 2);
      return idx + 3;
    }

    addRef(tok.value, true, false, idx);
    return idx + 1;
  };

  /**
   * Parses a SQLite `table-or-subquery` starting at `idx` (handling arbitrarily
   * nested parenthesized table expressions `(t)`, `((t))`, `(a, b)`, `(a JOIN b)`,
   * subqueries `(SELECT ...)`, `[schema.]fn(...)`, and `[schema.]table`).
   */
  const readTableSource = (idx: number, limit: number, isWrite: boolean): number => {
    if (idx >= limit) return idx;
    const tok = tokens[idx];
    if (!tok) return idx;

    if (!isWrite && tok.type === "punct" && tok.value === "(") {
      const closeIdx = findMatchingCloseParen(idx, limit);
      const innerStart = idx + 1;
      const firstInnerWord = upperWord(tokens[innerStart]);
      if (firstInnerWord === "SELECT" || firstInnerWord === "WITH" || firstInnerWord === "VALUES") {
        // Subquery in FROM/JOIN
        scanRange(innerStart, closeIdx);
        tableSourceCount += 1;
      } else {
        // Parenthesized table-or-subquery / join-clause: e.g. `FROM (todos)`, `FROM ((todos))`,
        // `FROM (todos a, todos b)`, `FROM (todos a JOIN todos b ON ...)`, `FROM ((SELECT 1) s)`.
        const consumed = parseTableSourceList(innerStart, closeIdx, false);
        if (consumed < closeIdx) {
          // Defense-in-depth: scan any trailing tokens inside parens
          scanRange(consumed, closeIdx);
        }
      }
      return closeIdx < limit ? closeIdx + 1 : limit;
    }

    if (isWrite) {
      return readWriteTarget(idx, limit);
    }

    if (!isNameToken(tok)) return idx;

    // Schema-qualified: `schema.table` or `schema.fn(...)`
    if (
      idx + 2 < limit &&
      tokens[idx + 1]?.type === "punct" &&
      tokens[idx + 1]!.value === "." &&
      isNameToken(tokens[idx + 2])
    ) {
      const schemaName = tok.value;
      const targetName = tokens[idx + 2]!.value;
      if (schemaName.toLowerCase() !== "main") {
        forbiddenSchemaRefs.push(`${schemaName}.${targetName}`);
      }
      if (idx + 3 < limit && tokens[idx + 3]?.type === "punct" && tokens[idx + 3]!.value === "(") {
        const fnLower = targetName.toLowerCase();
        if (fnLower.startsWith("pragma_") || fnLower.startsWith("sqlite_") || fnLower.startsWith("_")) {
          forbiddenFunctionRefs.push(`${schemaName}.${targetName}`);
        }
        addRef(targetName, false, true, idx + 2);
        const closeIdx = findMatchingCloseParen(idx + 3, limit);
        scanRange(idx + 4, closeIdx);
        tableSourceCount += 1;
        return closeIdx < limit ? closeIdx + 1 : limit;
      }
      addRef(targetName, false, true, idx + 2);
      tableSourceCount += 1;
      return idx + 3;
    }

    // Table-valued function: `fn(...)` (e.g. `json_each(...)` or `pragma_table_info(...)`)
    if (idx + 1 < limit && tokens[idx + 1]?.type === "punct" && tokens[idx + 1]!.value === "(") {
      const fnLower = tok.value.toLowerCase();
      if (fnLower.startsWith("pragma_") || fnLower.startsWith("sqlite_") || fnLower.startsWith("_")) {
        forbiddenFunctionRefs.push(tok.value);
      }
      const closeIdx = findMatchingCloseParen(idx + 1, limit);
      scanRange(idx + 2, closeIdx);
      tableSourceCount += 1;
      return closeIdx < limit ? closeIdx + 1 : limit;
    }

    addRef(tok.value, false, false, idx);
    tableSourceCount += 1;
    return idx + 1;
  };

  /**
   * Parses a full FROM/JOIN table-source list including aliases, `INDEXED BY` / `NOT INDEXED`,
   * comma-joins, explicit JOINs, and `ON` / `USING` join constraints.
   */
  const parseTableSourceList = (startIdx: number, limit: number, isWrite: boolean): number => {
    let cursor = startIdx;
    while (cursor < limit) {
      const nextCursor = readTableSource(cursor, limit, isWrite);
      if (nextCursor === cursor) break;
      cursor = skipAliasAndIndexHint(nextCursor, limit);
      if (isWrite) break;

      // Consume any join constraints (`ON <expr>` or `USING (...)`)
      while (cursor < limit) {
        const w = upperWord(tokens[cursor]);
        if (w === "USING" && cursor + 1 < limit && tokens[cursor + 1]?.type === "punct" && tokens[cursor + 1]!.value === "(") {
          const closeIdx = findMatchingCloseParen(cursor + 1, limit);
          cursor = closeIdx < limit ? closeIdx + 1 : limit;
          continue;
        }
        if (w === "ON") {
          cursor += 1;
          while (cursor < limit) {
            const ct = tokens[cursor]!;
            if (ct.type === "punct" && ct.value === "(") {
              const closeIdx = findMatchingCloseParen(cursor, limit);
              scanRange(cursor + 1, closeIdx);
              cursor = closeIdx < limit ? closeIdx + 1 : limit;
              continue;
            }
            if (ct.type === "punct" && ct.value === ",") break;
            if (ct.type === "word" && ON_STOP_WORDS.has(ct.value.toUpperCase())) break;
            cursor += 1;
          }
          continue;
        }
        break;
      }

      if (cursor < limit && tokens[cursor]?.type === "punct" && tokens[cursor]!.value === ",") {
        cursor += 1;
        continue;
      }
      const afterJoin = consumeJoinOperator(cursor, limit);
      if (afterJoin > cursor) {
        cursor = afterJoin;
        continue;
      }
      break;
    }
    return cursor;
  };

  const scanRange = (startIdx: number, endIdx: number): void => {
    const parenIsFromExprFunc: boolean[] = [];

    for (let i = startIdx; i < endIdx; i++) {
      const tok = tokens[i]!;

      if (tok.type === "punct" && tok.value === "(") {
        const prevW = i > startIdx ? upperWord(tokens[i - 1]) : "";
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
        const isDeleteFrom = i > startIdx && upperWord(tokens[i - 1]) === "DELETE";
        const cursor = parseTableSourceList(i + 1, endIdx, isDeleteFrom);
        i = Math.max(i, cursor - 1);
        continue;
      }

      if (upper === "JOIN") {
        const cursor = parseTableSourceList(i + 1, endIdx, false);
        if (cursor > i + 1) {
          i = cursor - 1;
        }
        continue;
      }

      if (upper === "INTO") {
        // INSERT [OR <conflict>] INTO table | REPLACE INTO table
        const prev1 = i > startIdx ? upperWord(tokens[i - 1]) : "";
        const prev3 = i - 3 >= startIdx ? upperWord(tokens[i - 3]) : "";
        const isInsertInto =
          prev1 === "INSERT" ||
          prev1 === "REPLACE" ||
          (CONFLICT_MODIFIERS.has(prev1) && i - 2 >= startIdx && upperWord(tokens[i - 2]) === "OR" && prev3 === "INSERT");
        if (isInsertInto) {
          const nextCursor = readWriteTarget(i + 1, endIdx);
          if (nextCursor > i + 1) {
            i = nextCursor - 1;
          }
        }
        continue;
      }

      if (upper === "UPDATE") {
        // Ignore ON CONFLICT (...) DO UPDATE SET ..., ON UPDATE ..., FOR UPDATE
        const prev = i > startIdx ? upperWord(tokens[i - 1]) : "";
        if (prev === "DO" || prev === "ON" || prev === "FOR") {
          continue;
        }
        let cursor = i + 1;
        if (
          cursor + 1 < endIdx &&
          upperWord(tokens[cursor]) === "OR" &&
          CONFLICT_MODIFIERS.has(upperWord(tokens[cursor + 1]))
        ) {
          cursor += 2;
        }
        const nextCursor = readWriteTarget(cursor, endIdx);
        if (nextCursor > cursor) {
          i = skipAliasAndIndexHint(nextCursor, endIdx) - 1;
        }
        continue;
      }
    }
  };

  scanRange(0, tokens.length);

  return { referenced, readTables, mutated, forbiddenSchemaRefs, forbiddenFunctionRefs, tableSourceCount };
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

export function validateUserSqlQuery(
  sql: string,
  mode: SqlValidationMode,
  allowedTables?: ReadonlySet<string> | readonly string[],
): ValidatedSqlQuery {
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

  // Check forbidden DDL/admin keywords, string-expansion bombs, paren depth, concat chains, and internal table prefixes
  let parenDepth = 0;
  let replaceDepth = 0;
  let totalReplaceCalls = 0;
  let hexQuoteDepth = 0;
  let totalHexQuoteCalls = 0;
  let subqueryDepth = 0;
  let concatOpCount = 0;
  let hasMultiTableStringAggregate = false;
  const parenKindStack: Array<"replace" | "hex_quote" | "concat" | "subquery" | "other"> = [];

  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i]!;
    if (tok.type === "punct" && tok.value === "(") {
      parenDepth += 1;
      if (parenDepth > MAX_SQL_PAREN_DEPTH) {
        throw new LiveError(
          "invalid",
          `SQL query exceeds maximum nesting depth (${MAX_SQL_PAREN_DEPTH}).`,
        );
      }
      const prev = tokens[i - 1];
      const prevLower = prev && (prev.type === "word" || prev.type === "ident") ? prev.value.toLowerCase() : "";
      const nextWord = upperWord(tokens[i + 1]);
      if (prevLower === "replace") {
        if (firstWord === "WITH" || subqueryDepth > 0) {
          throw new LiveError(
            "forbidden",
            "REPLACE() is not allowed inside CTEs (WITH) or subqueries in user queries.",
            403,
          );
        }
        if (replaceDepth >= 1 || totalReplaceCalls >= 1) {
          throw new LiveError(
            "forbidden",
            "Multiple or nested REPLACE() calls are not allowed in user queries.",
            403,
          );
        }
        replaceDepth += 1;
        totalReplaceCalls += 1;
        parenKindStack.push("replace");
      } else if (prevLower === "hex" || prevLower === "quote") {
        if (hexQuoteDepth >= 2 || totalHexQuoteCalls >= 2) {
          throw new LiveError(
            "forbidden",
            `Too many or deeply nested ${prev!.value}() calls are not allowed in user queries.`,
            403,
          );
        }
        hexQuoteDepth += 1;
        totalHexQuoteCalls += 1;
        parenKindStack.push("hex_quote");
      } else if (prevLower === "concat" || prevLower === "concat_ws") {
        concatOpCount += 1;
        if (concatOpCount > MAX_SQL_CONCAT_OPS) {
          throw new LiveError(
            "forbidden",
            `SQL query exceeds maximum string concatenation operations (${MAX_SQL_CONCAT_OPS}).`,
            403,
          );
        }
        parenKindStack.push("concat");
      } else if (
        prevLower === "group_concat" ||
        prevLower === "json_group_array" ||
        prevLower === "json_group_object"
      ) {
        hasMultiTableStringAggregate = true;
        parenKindStack.push("other");
      } else if (nextWord === "SELECT" || nextWord === "WITH" || nextWord === "VALUES") {
        subqueryDepth += 1;
        parenKindStack.push("subquery");
      } else {
        parenKindStack.push("other");
      }
      continue;
    }
    if (tok.type === "punct" && tok.value === ")") {
      parenDepth = Math.max(0, parenDepth - 1);
      const popped = parenKindStack.pop();
      if (popped === "replace") replaceDepth = Math.max(0, replaceDepth - 1);
      else if (popped === "hex_quote") hexQuoteDepth = Math.max(0, hexQuoteDepth - 1);
      else if (popped === "subquery") subqueryDepth = Math.max(0, subqueryDepth - 1);
      continue;
    }
    if (
      tok.type === "punct" &&
      tok.value === "," &&
      parenKindStack.length > 0 &&
      parenKindStack[parenKindStack.length - 1] === "concat"
    ) {
      concatOpCount += 1;
      if (concatOpCount > MAX_SQL_CONCAT_OPS) {
        throw new LiveError(
          "forbidden",
          `SQL query exceeds maximum string concatenation operations (${MAX_SQL_CONCAT_OPS}).`,
          403,
        );
      }
      continue;
    }
    if (
      tok.type === "punct" &&
      tok.value === "|" &&
      tokens[i + 1]?.type === "punct" &&
      tokens[i + 1]!.value === "|" &&
      tokens[i + 1]!.start === tok.start + 1
    ) {
      concatOpCount += 1;
      if (concatOpCount > MAX_SQL_CONCAT_OPS) {
        throw new LiveError(
          "forbidden",
          `SQL query exceeds maximum string concatenation operators (${MAX_SQL_CONCAT_OPS}).`,
          403,
        );
      }
      i += 1;
      continue;
    }
    if (replaceDepth > 0 && tok.type === "string" && tok.value.length > 256) {
      throw new LiveError(
        "payload_too_large",
        "String literal inside REPLACE() exceeds maximum allowed length (256 characters).",
        413,
      );
    }
    if (tok.type === "word") {
      const upper = tok.value.toUpperCase();
      if (FORBIDDEN_KEYWORDS.has(upper)) {
        throw new LiveError("invalid", `SQL keyword ${JSON.stringify(upper)} is not allowed in user queries.`);
      }
    }
    if (tok.type === "word" || tok.type === "ident") {
      const lower = tok.value.toLowerCase();
      const nextTok = tokens[i + 1];
      if (nextTok?.type === "punct" && nextTok.value === "(" && FORBIDDEN_SQL_FUNCTIONS.has(lower)) {
        throw new LiveError(
          "forbidden",
          `SQL function ${JSON.stringify(tok.value)} is not allowed in user queries.`,
          403,
        );
      }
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
  if (analysis.tableSourceCount > MAX_SQL_TABLE_SOURCES) {
    throw new LiveError(
      "forbidden",
      `SQL query exceeds maximum table/join sources (${MAX_SQL_TABLE_SOURCES}).`,
      403,
    );
  }
  if (hasMultiTableStringAggregate && analysis.tableSourceCount > 1) {
    throw new LiveError(
      "forbidden",
      "Aggregate string/JSON builders (group_concat, json_group_array, json_group_object) are not allowed in multi-table joins.",
      403,
    );
  }

  const allowedLower =
    allowedTables !== undefined
      ? new Set(Array.from(allowedTables, (t) => t.toLowerCase()))
      : null;

  for (const table of analysis.referenced) {
    if (isInternalTableName(table)) {
      throw new LiveError(
        "forbidden",
        `Access to internal or reserved table ${JSON.stringify(table)} is not allowed.`,
        403,
      );
    }
    if (allowedLower !== null && !allowedLower.has(table.toLowerCase())) {
      throw new LiveError(
        "forbidden",
        `Access to non-schema table ${JSON.stringify(table)} is not allowed.`,
        403,
      );
    }
  }

  // Prevent exponential self-doubling bombs (`INSERT INTO t SELECT ... FROM t`, including `main.t`, comma-joins, and CTEs)
  if (mode === "write" && (firstWord === "INSERT" || firstWord === "REPLACE" || mainKeyword === "INSERT" || mainKeyword === "REPLACE")) {
    const hasSelect = tokens.some((t) => t.type === "word" && t.value.toUpperCase() === "SELECT");
    if (hasSelect && analysis.mutated.length > 0) {
      const mutatedLower = new Set(analysis.mutated.map((t) => t.toLowerCase()));
      for (const readTable of analysis.readTables) {
        if (mutatedLower.has(readTable.toLowerCase())) {
          throw new LiveError(
            "forbidden",
            `Self-referential INSERT/REPLACE ... SELECT on table ${JSON.stringify(readTable)} is not allowed.`,
            403,
          );
        }
      }
    }
  }

  return {
    sql: cleanSql,
    mode,
    tables: analysis.referenced,
    mutatedTables: analysis.mutated,
    hasReplaceCall: totalReplaceCalls > 0,
  };
}
