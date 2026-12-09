import { AndromedusError } from "./types.js";
import {
  isValidator,
  v,
  type Id,
  type InferShape,
  type Simplify,
  type SqlColumnType,
  type Validator,
  type ValidatorKind,
  type ValidatorShape,
} from "./values.js";

export type { Id };

// ---------------------------------------------------------------------------
// Identifier validation
// ---------------------------------------------------------------------------

const IDENT_RE = /^[a-zA-Z][a-zA-Z0-9_]{0,62}$/;

const RESERVED_TABLE_PREFIXES = [
  "_",
  "sqlite_",
  "live_queue_",
  "live_workflow_",
  "dev_",
] as const;

const RESERVED_SQL_WORDS = new Set([
  "select",
  "table",
  "index",
  "where",
  "from",
  "order",
  "group",
  "limit",
  "create",
  "drop",
  "alter",
  "insert",
  "update",
  "delete",
  "having",
  "distinct",
  "union",
  "join",
  "primary",
  "foreign",
  "constraint",
  "pragma",
]);

const RESERVED_SYSTEM_COLUMNS = new Set(["_id", "_creationTime"]);

export function validateTableName(name: string): void {
  if (typeof name !== "string" || name.length === 0) {
    throw new AndromedusError("invalid", "Table name must be a non-empty string.");
  }
  const lower = name.toLowerCase();
  for (const prefix of RESERVED_TABLE_PREFIXES) {
    if (lower.startsWith(prefix)) {
      throw new AndromedusError(
        "invalid",
        `Invalid table name "${name}": prefix "${prefix}" is reserved.`,
      );
    }
  }
  if (!IDENT_RE.test(name)) {
    throw new AndromedusError(
      "invalid",
      `Invalid table name "${name}": must match /^[a-zA-Z][a-zA-Z0-9_]{0,62}$/.`,
    );
  }
  if (RESERVED_SQL_WORDS.has(lower)) {
    throw new AndromedusError(
      "invalid",
      `Invalid table name "${name}": SQL reserved keyword is not allowed.`,
    );
  }
}

export function validateColumnName(name: string): void {
  if (typeof name !== "string" || name.length === 0) {
    throw new AndromedusError("invalid", "Column name must be a non-empty string.");
  }
  if (RESERVED_SYSTEM_COLUMNS.has(name)) {
    throw new AndromedusError(
      "invalid",
      `Invalid column name "${name}": system columns "_id" and "_creationTime" are added automatically.`,
    );
  }
  if (!IDENT_RE.test(name)) {
    throw new AndromedusError(
      "invalid",
      `Invalid column name "${name}": must match /^[a-zA-Z][a-zA-Z0-9_]{0,62}$/.`,
    );
  }
}

function validateIndexName(name: string): void {
  if (typeof name !== "string" || !IDENT_RE.test(name)) {
    throw new AndromedusError(
      "invalid",
      `Invalid index name "${name}": must match /^[a-zA-Z][a-zA-Z0-9_]{0,62}$/.`,
    );
  }
}

// ---------------------------------------------------------------------------
// Schema & table definition types
// ---------------------------------------------------------------------------

export type SqlDialect = "sqlite" | "postgres";

export interface IndexSpec {
  name: string;
  fields: readonly string[];
  unique: boolean;
}

export interface SearchIndexSpec {
  name: string;
  searchField: string;
  filterFields: readonly string[];
}

export interface VectorIndexSpec {
  name: string;
  vectorField: string;
  dimensions: number;
  filterFields: readonly string[];
}

export interface ColumnSnapshot {
  name: string;
  kind: ValidatorKind;
  sqlType: SqlColumnType;
  optional: boolean;
  nullable: boolean;
  refTable?: string;
  jsonSchema: Record<string, unknown>;
}

export interface TableSnapshot {
  name: string;
  columns: ColumnSnapshot[];
  indexes: IndexSpec[];
  searchIndexes: SearchIndexSpec[];
  vectorIndexes: VectorIndexSpec[];
}

export interface SchemaSnapshot {
  version: 1;
  tables: Record<string, TableSnapshot>;
}

export const TABLE_DEF_SYMBOL: unique symbol = Symbol.for("andromedus.tableDef") as never;
export const SCHEMA_DEF_SYMBOL: unique symbol = Symbol.for("andromedus.schemaDef") as never;

export interface TableDefinition<
  Fields extends ValidatorShape = ValidatorShape,
  Indexes extends Record<string, readonly string[]> = Record<string, readonly string[]>,
> {
  readonly [TABLE_DEF_SYMBOL]: true;
  readonly fields: Fields;
  readonly validator: Validator<InferShape<Fields>, false>;
  readonly indexes: readonly IndexSpec[];
  readonly searchIndexes: readonly SearchIndexSpec[];
  readonly vectorIndexes: readonly VectorIndexSpec[];
  readonly _indexes?: Indexes;

  index<
    Name extends string,
    const IndexFields extends readonly ((keyof Fields & string) | "_creationTime")[],
  >(
    name: Name,
    fields: IndexFields,
  ): TableDefinition<Fields, Indexes & Record<Name, IndexFields>>;

  uniqueIndex<
    Name extends string,
    const IndexFields extends readonly (keyof Fields & string)[],
  >(
    name: Name,
    fields: IndexFields,
  ): TableDefinition<Fields, Indexes & Record<Name, IndexFields>>;

  searchIndex<Name extends string>(
    name: Name,
    config: {
      searchField: keyof Fields & string;
      filterFields?: readonly (keyof Fields & string)[];
    },
  ): TableDefinition<Fields, Indexes>;

  vectorIndex<Name extends string>(
    name: Name,
    config: {
      vectorField: keyof Fields & string;
      dimensions: number;
      filterFields?: readonly (keyof Fields & string)[];
    },
  ): TableDefinition<Fields, Indexes>;
}

export interface SchemaDefinition<
  Tables extends Record<string, TableDefinition<any, any>> = Record<
    string,
    TableDefinition<any, any>
  >,
> {
  readonly [SCHEMA_DEF_SYMBOL]: true;
  readonly tables: Tables;
  toSnapshot(): SchemaSnapshot;
  toSql(dialect?: SqlDialect): string[];
}

// ---------------------------------------------------------------------------
// DataModel type helpers
// ---------------------------------------------------------------------------

export type SystemFields<TableName extends string> = {
  _id: Id<TableName>;
  _creationTime: number;
};

export type DocumentFromTable<
  TableName extends string,
  TDef extends TableDefinition<any, any>,
> = Simplify<SystemFields<TableName> & InferShape<TDef["fields"]>>;

export type GenericTableInfo = {
  document: Record<string, unknown>;
  fieldPaths?: string;
  indexes: Record<string, readonly string[]>;
};

export type GenericDataModel = Record<string, GenericTableInfo>;

export type DataModelFromSchema<TSchema extends SchemaDefinition<any>> = {
  [TableName in keyof TSchema["tables"] & string]: {
    document: DocumentFromTable<TableName, TSchema["tables"][TableName]>;
    fieldPaths: keyof DocumentFromTable<TableName, TSchema["tables"][TableName]> & string;
    indexes: TSchema["tables"][TableName] extends TableDefinition<any, infer Idx>
      ? Idx
      : Record<string, readonly string[]>;
  };
};

export type TableNamesInDataModel<DM extends GenericDataModel> = keyof DM & string;

export type Doc<
  DM extends GenericDataModel,
  T extends TableNamesInDataModel<DM>,
> = DM[T]["document"];

// ---------------------------------------------------------------------------
// defineTable & defineSchema
// ---------------------------------------------------------------------------

function makeTableDefinition<
  Fields extends ValidatorShape,
  Indexes extends Record<string, readonly string[]>,
>(
  fields: Fields,
  validator: Validator<InferShape<Fields>, false>,
  indexes: readonly IndexSpec[],
  searchIndexes: readonly SearchIndexSpec[],
  vectorIndexes: readonly VectorIndexSpec[],
): TableDefinition<Fields, Indexes> {
  const fieldNames = new Set(Object.keys(fields));

  const assertFieldExists = (field: string, allowCreationTime: boolean, context: string) => {
    if (field === "_creationTime" && allowCreationTime) return;
    if (!fieldNames.has(field)) {
      throw new AndromedusError(
        "invalid",
        `${context}: field "${field}" does not exist on table definition.`,
      );
    }
  };

  const assertUniqueIndexName = (name: string) => {
    validateIndexName(name);
    if (
      indexes.some((i) => i.name === name) ||
      searchIndexes.some((i) => i.name === name) ||
      vectorIndexes.some((i) => i.name === name)
    ) {
      throw new AndromedusError("invalid", `Duplicate index name "${name}" on table.`);
    }
  };

  const def: TableDefinition<Fields, Indexes> = {
    [TABLE_DEF_SYMBOL]: true,
    fields,
    validator,
    indexes: Object.freeze([...indexes]),
    searchIndexes: Object.freeze([...searchIndexes]),
    vectorIndexes: Object.freeze([...vectorIndexes]),

    index(name, indexFields) {
      assertUniqueIndexName(name);
      if (!Array.isArray(indexFields) || indexFields.length === 0) {
        throw new AndromedusError(
          "invalid",
          `Index "${name}" must specify at least one field.`,
        );
      }
      for (const f of indexFields) {
        assertFieldExists(f, true, `Index "${name}"`);
      }
      return makeTableDefinition(
        fields,
        validator,
        [...indexes, { name, fields: [...indexFields], unique: false }],
        searchIndexes,
        vectorIndexes,
      );
    },

    uniqueIndex(name, indexFields) {
      assertUniqueIndexName(name);
      if (!Array.isArray(indexFields) || indexFields.length === 0) {
        throw new AndromedusError(
          "invalid",
          `Unique index "${name}" must specify at least one field.`,
        );
      }
      for (const f of indexFields) {
        assertFieldExists(f, false, `Unique index "${name}"`);
      }
      return makeTableDefinition(
        fields,
        validator,
        [...indexes, { name, fields: [...indexFields], unique: true }],
        searchIndexes,
        vectorIndexes,
      );
    },

    searchIndex(name, config) {
      assertUniqueIndexName(name);
      assertFieldExists(config.searchField, false, `Search index "${name}"`);
      const filterFields = config.filterFields ? [...config.filterFields] : [];
      for (const f of filterFields) {
        assertFieldExists(f, false, `Search index "${name}"`);
      }
      return makeTableDefinition(
        fields,
        validator,
        indexes,
        [
          ...searchIndexes,
          {
            name,
            searchField: config.searchField,
            filterFields,
          },
        ],
        vectorIndexes,
      );
    },

    vectorIndex(name, config) {
      assertUniqueIndexName(name);
      assertFieldExists(config.vectorField, false, `Vector index "${name}"`);
      if (!Number.isInteger(config.dimensions) || config.dimensions <= 0) {
        throw new AndromedusError(
          "invalid",
          `Vector index "${name}" requires a positive integer \`dimensions\`.`,
        );
      }
      const filterFields = config.filterFields ? [...config.filterFields] : [];
      for (const f of filterFields) {
        assertFieldExists(f, false, `Vector index "${name}"`);
      }
      return makeTableDefinition(
        fields,
        validator,
        indexes,
        searchIndexes,
        [
          ...vectorIndexes,
          {
            name,
            vectorField: config.vectorField,
            dimensions: config.dimensions,
            filterFields,
          },
        ],
      );
    },
  };

  return Object.freeze(def);
}

export function defineTable<Fields extends ValidatorShape>(
  fields: Fields,
): TableDefinition<Fields, Record<string, never>> {
  if (typeof fields !== "object" || fields === null || Array.isArray(fields)) {
    throw new AndromedusError("invalid", "defineTable() requires a fields object.");
  }
  const clonedFields: Record<string, Validator<any, boolean>> = {};
  for (const [colName, colValidator] of Object.entries(fields)) {
    validateColumnName(colName);
    if (!isValidator(colValidator)) {
      throw new AndromedusError(
        "invalid",
        `Column "${colName}" must be an Andromedus validator created with \`v.*\`.`,
      );
    }
    clonedFields[colName] = colValidator;
  }

  const frozenFields = Object.freeze(clonedFields) as Fields;
  const validator = v.object(frozenFields);
  return makeTableDefinition<Fields, Record<string, never>>(
    frozenFields,
    validator,
    [],
    [],
    [],
  );
}

function extractRefTable(validator: Validator<any, any>): string | undefined {
  if (validator.kind === "id" && typeof validator.metadata?.table === "string") {
    return validator.metadata.table;
  }
  if (
    (validator.kind === "optional" || validator.kind === "nullable") &&
    isValidator(validator.metadata?.inner)
  ) {
    return extractRefTable(validator.metadata.inner);
  }
  return undefined;
}

function buildColumnSnapshot(name: string, validator: Validator<any, boolean>): ColumnSnapshot {
  const refTable = extractRefTable(validator);
  return {
    name,
    kind: validator.kind,
    sqlType: validator.sqlType,
    optional: validator._optional,
    nullable: validator.nullable,
    ...(refTable !== undefined ? { refTable } : {}),
    jsonSchema: validator.toJsonSchema(),
  };
}

export function isTableDefinition(value: unknown): value is TableDefinition<any, any> {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as Record<PropertyKey, unknown>)[TABLE_DEF_SYMBOL] === true
  );
}

export function isSchemaDefinition(value: unknown): value is SchemaDefinition<any> {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as Record<PropertyKey, unknown>)[SCHEMA_DEF_SYMBOL] === true
  );
}

export function defineSchema<Tables extends Record<string, TableDefinition<any, any>>>(
  tables: Tables,
): SchemaDefinition<Tables> {
  if (typeof tables !== "object" || tables === null || Array.isArray(tables)) {
    throw new AndromedusError("invalid", "defineSchema() requires a tables object.");
  }
  for (const [tableName, tableDef] of Object.entries(tables)) {
    validateTableName(tableName);
    if (!isTableDefinition(tableDef)) {
      throw new AndromedusError(
        "invalid",
        `Table "${tableName}" must be created with defineTable().`,
      );
    }
  }

  const frozenTables = Object.freeze({ ...tables }) as Tables;

  const toSnapshot = (): SchemaSnapshot => {
    const sortedNames = Object.keys(frozenTables).sort();
    const snapshotTables: Record<string, TableSnapshot> = {};

    for (const tableName of sortedNames) {
      const def = frozenTables[tableName]!;
      const columns = Object.entries(def.fields as ValidatorShape)
        .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
        .map(([colName, colVal]) => buildColumnSnapshot(colName, colVal));

      const indexes = [...def.indexes]
        .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
        .map((idx) => ({
          name: idx.name,
          fields: [...idx.fields],
          unique: idx.unique,
        }));

      const searchIndexes = [...def.searchIndexes]
        .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
        .map((idx) => ({
          name: idx.name,
          searchField: idx.searchField,
          filterFields: [...idx.filterFields],
        }));

      const vectorIndexes = [...def.vectorIndexes]
        .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
        .map((idx) => ({
          name: idx.name,
          vectorField: idx.vectorField,
          dimensions: idx.dimensions,
          filterFields: [...idx.filterFields],
        }));

      snapshotTables[tableName] = {
        name: tableName,
        columns,
        indexes,
        searchIndexes,
        vectorIndexes,
      };
    }

    return {
      version: 1,
      tables: snapshotTables,
    };
  };

  const toSql = (dialect: SqlDialect = "sqlite"): string[] => {
    return compileSchemaSql(toSnapshot(), dialect);
  };

  const schema: SchemaDefinition<Tables> = {
    [SCHEMA_DEF_SYMBOL]: true,
    tables: frozenTables,
    toSnapshot,
    toSql,
  };

  return Object.freeze(schema);
}

// ---------------------------------------------------------------------------
// SQL compilation & forward migration diffing
// ---------------------------------------------------------------------------

function quoteIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

export function mapSqlColumnType(sqlType: SqlColumnType, dialect: SqlDialect): string {
  if (dialect === "postgres") {
    switch (sqlType) {
      case "TEXT":
        return "TEXT";
      case "REAL":
        return "DOUBLE PRECISION";
      case "INTEGER":
        return "BIGINT";
      case "BOOLEAN":
        return "BOOLEAN";
      case "JSON":
        return "JSONB";
    }
  }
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

function safeNotNullDefault(sqlType: SqlColumnType, dialect: SqlDialect): string {
  switch (sqlType) {
    case "TEXT":
      return "''";
    case "REAL":
    case "INTEGER":
      return "0";
    case "BOOLEAN":
      return dialect === "postgres" ? "FALSE" : "0";
    case "JSON":
      return dialect === "postgres" ? "'null'::jsonb" : "'null'";
  }
}

function compileCreateTable(table: TableSnapshot, dialect: SqlDialect): string {
  const colDefs: string[] = [
    `${quoteIdent("_id")} TEXT PRIMARY KEY NOT NULL`,
    `${quoteIdent("_creationTime")} ${mapSqlColumnType("REAL", dialect)} NOT NULL`,
  ];

  for (const col of table.columns) {
    const mapped = mapSqlColumnType(col.sqlType, dialect);
    const notNull = !col.optional && !col.nullable ? " NOT NULL" : "";
    colDefs.push(`${quoteIdent(col.name)} ${mapped}${notNull}`);
  }

  return `CREATE TABLE IF NOT EXISTS ${quoteIdent(table.name)} (${colDefs.join(", ")})`;
}

function compileCreateIndex(
  tableName: string,
  index: IndexSpec,
): string {
  const uniqueSql = index.unique ? "UNIQUE " : "";
  const idxName = `idx_${tableName}_${index.name}`;
  const cols = index.fields.map(quoteIdent).join(", ");
  return `CREATE ${uniqueSql}INDEX IF NOT EXISTS ${quoteIdent(idxName)} ON ${quoteIdent(tableName)} (${cols})`;
}

function compileAddColumn(
  tableName: string,
  col: ColumnSnapshot,
  dialect: SqlDialect,
): string {
  const mapped = mapSqlColumnType(col.sqlType, dialect);
  const isNotNull = !col.optional && !col.nullable;
  if (isNotNull) {
    const def = safeNotNullDefault(col.sqlType, dialect);
    return `ALTER TABLE ${quoteIdent(tableName)} ADD COLUMN ${quoteIdent(col.name)} ${mapped} NOT NULL DEFAULT ${def}`;
  }
  return `ALTER TABLE ${quoteIdent(tableName)} ADD COLUMN ${quoteIdent(col.name)} ${mapped}`;
}

export function compileSchemaSql(
  snapshot: SchemaSnapshot,
  dialect: SqlDialect = "sqlite",
): string[] {
  const statements: string[] = [];
  const tableNames = Object.keys(snapshot.tables).sort();

  for (const tableName of tableNames) {
    const table = snapshot.tables[tableName]!;
    statements.push(compileCreateTable(table, dialect));
    for (const index of table.indexes) {
      statements.push(compileCreateIndex(table.name, index));
    }
  }

  return statements;
}

export type SchemaChangeKind =
  | "create_table"
  | "add_column"
  | "create_index"
  | "drop_table"
  | "drop_column"
  | "alter_column_type"
  | "alter_column_nullability"
  | "drop_index"
  | "alter_index";

export interface SchemaChange {
  kind: SchemaChangeKind;
  table: string;
  column?: string;
  index?: string;
  destructive: boolean;
  detail: string;
}

export interface SchemaDiffResult {
  statements: string[];
  changes: SchemaChange[];
  warnings: string[];
  destructiveChanges: SchemaChange[];
}

function arraysEqual(a: readonly string[], b: readonly string[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

export function diffSchemas(
  previous: SchemaSnapshot | null,
  next: SchemaSnapshot,
  dialect: SqlDialect = "sqlite",
): SchemaDiffResult {
  const statements: string[] = [];
  const changes: SchemaChange[] = [];
  const warnings: string[] = [];
  const destructiveChanges: SchemaChange[] = [];

  const recordDestructive = (change: SchemaChange) => {
    changes.push(change);
    destructiveChanges.push(change);
    warnings.push(change.detail);
  };

  const nextTableNames = Object.keys(next.tables).sort();

  if (previous === null) {
    for (const tableName of nextTableNames) {
      const table = next.tables[tableName]!;
      changes.push({
        kind: "create_table",
        table: tableName,
        destructive: false,
        detail: `Create table "${tableName}"`,
      });
      statements.push(compileCreateTable(table, dialect));

      for (const index of table.indexes) {
        changes.push({
          kind: "create_index",
          table: tableName,
          index: index.name,
          destructive: false,
          detail: `Create ${index.unique ? "unique " : ""}index "${index.name}" on "${tableName}" (${index.fields.join(", ")})`,
        });
        statements.push(compileCreateIndex(tableName, index));
      }
    }

    return { statements, changes, warnings, destructiveChanges };
  }

  for (const tableName of nextTableNames) {
    const nextTable = next.tables[tableName]!;
    const prevTable = previous.tables[tableName];

    if (!prevTable) {
      changes.push({
        kind: "create_table",
        table: tableName,
        destructive: false,
        detail: `Create table "${tableName}"`,
      });
      statements.push(compileCreateTable(nextTable, dialect));

      for (const index of nextTable.indexes) {
        changes.push({
          kind: "create_index",
          table: tableName,
          index: index.name,
          destructive: false,
          detail: `Create ${index.unique ? "unique " : ""}index "${index.name}" on "${tableName}" (${index.fields.join(", ")})`,
        });
        statements.push(compileCreateIndex(tableName, index));
      }
      continue;
    }

    const prevCols = new Map(prevTable.columns.map((c) => [c.name, c]));
    const nextCols = new Map(nextTable.columns.map((c) => [c.name, c]));

    for (const nextCol of nextTable.columns) {
      const prevCol = prevCols.get(nextCol.name);
      if (!prevCol) {
        changes.push({
          kind: "add_column",
          table: tableName,
          column: nextCol.name,
          destructive: false,
          detail: `Add column "${nextCol.name}" (${nextCol.sqlType}) to "${tableName}"`,
        });
        statements.push(compileAddColumn(tableName, nextCol, dialect));
      } else {
        if (prevCol.sqlType !== nextCol.sqlType) {
          recordDestructive({
            kind: "alter_column_type",
            table: tableName,
            column: nextCol.name,
            destructive: true,
            detail: `Column "${tableName}.${nextCol.name}" changed SQL type from ${prevCol.sqlType} to ${nextCol.sqlType}; skipped automatic destructive migration.`,
          });
        }
        const wasNullable = prevCol.optional || prevCol.nullable;
        const isNullable = nextCol.optional || nextCol.nullable;
        if (wasNullable && !isNullable) {
          recordDestructive({
            kind: "alter_column_nullability",
            table: tableName,
            column: nextCol.name,
            destructive: true,
            detail: `Column "${tableName}.${nextCol.name}" tightened from nullable to NOT NULL; skipped automatic destructive migration.`,
          });
        }
      }
    }

    for (const prevCol of prevTable.columns) {
      if (!nextCols.has(prevCol.name)) {
        recordDestructive({
          kind: "drop_column",
          table: tableName,
          column: prevCol.name,
          destructive: true,
          detail: `Column "${tableName}.${prevCol.name}" was removed from schema; column retained to prevent data loss.`,
        });
      }
    }

    const prevIndexes = new Map(prevTable.indexes.map((i) => [i.name, i]));
    const nextIndexes = new Map(nextTable.indexes.map((i) => [i.name, i]));

    for (const nextIdx of nextTable.indexes) {
      const prevIdx = prevIndexes.get(nextIdx.name);
      if (!prevIdx) {
        changes.push({
          kind: "create_index",
          table: tableName,
          index: nextIdx.name,
          destructive: false,
          detail: `Create ${nextIdx.unique ? "unique " : ""}index "${nextIdx.name}" on "${tableName}" (${nextIdx.fields.join(", ")})`,
        });
        statements.push(compileCreateIndex(tableName, nextIdx));
      } else if (
        prevIdx.unique !== nextIdx.unique ||
        !arraysEqual(prevIdx.fields, nextIdx.fields)
      ) {
        recordDestructive({
          kind: "alter_index",
          table: tableName,
          index: nextIdx.name,
          destructive: true,
          detail: `Index "${nextIdx.name}" on "${tableName}" changed definition; skipped automatic drop/recreate.`,
        });
      }
    }

    for (const prevIdx of prevTable.indexes) {
      if (!nextIndexes.has(prevIdx.name)) {
        recordDestructive({
          kind: "drop_index",
          table: tableName,
          index: prevIdx.name,
          destructive: true,
          detail: `Index "${prevIdx.name}" on "${tableName}" was removed from schema; skipped automatic drop.`,
        });
      }
    }
  }

  const prevTableNames = Object.keys(previous.tables).sort();
  for (const prevTableName of prevTableNames) {
    if (!(prevTableName in next.tables)) {
      recordDestructive({
        kind: "drop_table",
        table: prevTableName,
        destructive: true,
        detail: `Table "${prevTableName}" was removed from schema; table retained to prevent data loss.`,
      });
    }
  }

  return { statements, changes, warnings, destructiveChanges };
}
