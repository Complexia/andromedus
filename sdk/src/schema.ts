import {
  AndromedusError,
  type SchemaCompatibilityIssue,
  type SchemaCompatibilityLevel,
  type SchemaCompatibilityReport,
  type VectorMetric,
} from "./types.js";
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

export interface ClusteredTableOptions {
  /**
   * Whether to maintain a unique secondary index on `_id` so point lookups (`get`/`patch`/`delete`)
   * remain O(log N) (default `true`). Set to `false` for append-only tables so each insert is
   * a single SQLite B-tree write.
   */
  idIndex?: boolean;
}

export interface ClusteredTableSpec {
  fields: readonly string[];
  idIndex?: boolean;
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
  clustered?: { fields: string[]; idIndex?: boolean };
  partitionBy?: string;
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
  readonly clusteredConfig?: ClusteredTableSpec;
  readonly partitionField?: string;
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

  clustered<
    const ClusteredFields extends readonly ((keyof Fields & string) | "_creationTime" | "_id")[],
  >(
    fields: ClusteredFields,
    options?: ClusteredTableOptions,
  ): TableDefinition<Fields, Indexes>;

  partitionBy(field: keyof Fields & string): TableDefinition<Fields, Indexes>;
}

export interface CompileSchemaSqlOptions {
  /** Whether to emit SQLite FTS5 virtual tables and sync triggers for search indexes (default true). */
  includeFts?: boolean;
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
  toSql(dialect?: SqlDialect, options?: CompileSchemaSqlOptions): string[];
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
  clusteredConfig?: ClusteredTableSpec,
  partitionField?: string,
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

  const assertRequiredScalarField = (
    field: string,
    allowSystemColumns: boolean,
    context: string,
  ) => {
    if (allowSystemColumns && (field === "_id" || field === "_creationTime")) {
      return;
    }
    assertFieldExists(field, false, context);
    const colValidator = fields[field]!;
    if (colValidator._optional || colValidator.nullable) {
      throw new AndromedusError(
        "invalid",
        `${context}: field "${field}" must be required and non-nullable.`,
      );
    }
    if (colValidator.sqlType === "JSON") {
      throw new AndromedusError(
        "invalid",
        `${context}: field "${field}" must be a scalar (non-JSON) column.`,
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
    ...(clusteredConfig !== undefined ? { clusteredConfig } : {}),
    ...(partitionField !== undefined ? { partitionField } : {}),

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
        clusteredConfig,
        partitionField,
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
        clusteredConfig,
        partitionField,
      );
    },

    searchIndex(name, config) {
      if (clusteredConfig !== undefined) {
        throw new AndromedusError(
          "invalid",
          `Search index "${name}" cannot be added to a clustered WITHOUT ROWID table (FTS5 requires rowid).`,
        );
      }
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
        clusteredConfig,
        partitionField,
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
        clusteredConfig,
        partitionField,
      );
    },

    clustered(clusteredFields, options) {
      if (clusteredConfig !== undefined) {
        throw new AndromedusError(
          "invalid",
          "Table already defines a clustered primary key.",
        );
      }
      if (searchIndexes.length > 0) {
        throw new AndromedusError(
          "invalid",
          "Clustered WITHOUT ROWID tables cannot have search indexes (FTS5 requires rowid).",
        );
      }
      if (!Array.isArray(clusteredFields) || clusteredFields.length === 0) {
        throw new AndromedusError(
          "invalid",
          "clustered() must specify at least one field.",
        );
      }
      if (
        options !== undefined &&
        (typeof options !== "object" || options === null || Array.isArray(options))
      ) {
        throw new AndromedusError("invalid", "clustered() options must be an object.");
      }
      if (options?.idIndex !== undefined && typeof options.idIndex !== "boolean") {
        throw new AndromedusError("invalid", "clustered() option `idIndex` must be a boolean.");
      }

      const seen = new Set<string>();
      const normalizedFields: string[] = [];
      for (const f of clusteredFields) {
        if (typeof f !== "string" || f.length === 0) {
          throw new AndromedusError("invalid", "clustered() field names must be non-empty strings.");
        }
        assertRequiredScalarField(f, true, "clustered()");
        const lower = f.toLowerCase();
        if (seen.has(lower)) {
          throw new AndromedusError("invalid", `Duplicate field "${f}" in clustered().`);
        }
        seen.add(lower);
        normalizedFields.push(f);
      }

      const nextClustered: ClusteredTableSpec = Object.freeze({
        fields: Object.freeze(normalizedFields),
        idIndex: options?.idIndex ?? true,
      });

      return makeTableDefinition(
        fields,
        validator,
        indexes,
        searchIndexes,
        vectorIndexes,
        nextClustered,
        partitionField,
      );
    },

    partitionBy(field) {
      if (partitionField !== undefined) {
        throw new AndromedusError("invalid", "Table already defines a partitionBy field.");
      }
      if (typeof field !== "string" || field.length === 0) {
        throw new AndromedusError("invalid", "partitionBy() requires a non-empty field name.");
      }
      assertRequiredScalarField(field, false, "partitionBy()");
      return makeTableDefinition(
        fields,
        validator,
        indexes,
        searchIndexes,
        vectorIndexes,
        clusteredConfig,
        field,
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
        ...(def.clusteredConfig
          ? {
              clustered: {
                fields: [...def.clusteredConfig.fields],
                idIndex: def.clusteredConfig.idIndex !== false,
              },
            }
          : {}),
        ...(def.partitionField !== undefined ? { partitionBy: def.partitionField } : {}),
      };
    }

    return {
      version: 1,
      tables: snapshotTables,
    };
  };

  const toSql = (dialect: SqlDialect = "sqlite", options?: CompileSchemaSqlOptions): string[] => {
    return compileSchemaSql(toSnapshot(), dialect, options);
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

function getClusteredPrimaryKeyFields(clustered: { fields: readonly string[] }): string[] {
  const pkFields = [...clustered.fields];
  if (!pkFields.some((f) => f.toLowerCase() === "_id")) {
    pkFields.push("_id");
  }
  return pkFields;
}

function isIndexRedundantWithClusteredPk(
  index: { fields: readonly string[]; unique?: boolean },
  pkFields: readonly string[],
): boolean {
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

function shouldEmitClusteredIdIndex(
  clustered: { fields: readonly string[]; idIndex?: boolean },
  pkFields: readonly string[],
): boolean {
  if (clustered.idIndex === false) return false;
  if (pkFields.length === 1 && pkFields[0]!.toLowerCase() === "_id") return false;
  return true;
}

function compileClusteredIdIndex(tableName: string): string {
  const idxName = `idx_${tableName}__id`;
  return `CREATE UNIQUE INDEX IF NOT EXISTS ${quoteIdent(idxName)} ON ${quoteIdent(tableName)} ("_id")`;
}

function clusteredSpecsMatch(
  a: { fields: readonly string[]; idIndex?: boolean } | undefined,
  b: { fields: readonly string[]; idIndex?: boolean } | undefined,
): boolean {
  if (!a && !b) return true;
  if (!a || !b) return false;
  if ((a.idIndex !== false) !== (b.idIndex !== false)) return false;
  if (a.fields.length !== b.fields.length) return false;
  for (let i = 0; i < a.fields.length; i++) {
    if (a.fields[i] !== b.fields[i]) return false;
  }
  return true;
}

function compileCreateTable(table: TableSnapshot, dialect: SqlDialect): string {
  if (table.clustered) {
    const pkFields = getClusteredPrimaryKeyFields(table.clustered);
    const colDefs: string[] = [
      `${quoteIdent("_id")} TEXT NOT NULL`,
      `${quoteIdent("_creationTime")} ${mapSqlColumnType("REAL", dialect)} NOT NULL`,
    ];

    for (const col of table.columns) {
      const mapped = mapSqlColumnType(col.sqlType, dialect);
      const notNull = !col.optional && !col.nullable ? " NOT NULL" : "";
      colDefs.push(`${quoteIdent(col.name)} ${mapped}${notNull}`);
    }

    const pkSql = pkFields.map(quoteIdent).join(", ");
    colDefs.push(`PRIMARY KEY (${pkSql})`);
    const withoutRowid = dialect === "sqlite" ? " WITHOUT ROWID" : "";
    return `CREATE TABLE IF NOT EXISTS ${quoteIdent(table.name)} (${colDefs.join(", ")})${withoutRowid}`;
  }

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

function compileSearchIndexSql(
  tableName: string,
  index: SearchIndexSpec,
  dialect: SqlDialect,
  options?: CompileSchemaSqlOptions,
): string[] {
  const stmts: string[] = [];
  const ftsName = `fts_${tableName}_${index.name}`;
  const filterIdxName = `idx_${tableName}_${index.name}_filters`;
  const quotedTable = quoteIdent(tableName);
  const quotedField = quoteIdent(index.searchField);
  const quotedFts = quoteIdent(ftsName);

  if (dialect === "postgres") {
    stmts.push(
      `CREATE INDEX IF NOT EXISTS ${quotedFts} ON ${quotedTable} USING GIN (to_tsvector('english', coalesce(${quotedField}, '')))`,
    );
    if (index.filterFields.length > 0) {
      const filterCols = index.filterFields.map(quoteIdent).join(", ");
      stmts.push(
        `CREATE INDEX IF NOT EXISTS ${quoteIdent(filterIdxName)} ON ${quotedTable} (${filterCols})`,
      );
    }
    return stmts;
  }

  const includeFts = options?.includeFts ?? true;
  if (includeFts) {
    const aiName = quoteIdent(`trg_${ftsName}_ai`);
    const adName = quoteIdent(`trg_${ftsName}_ad`);
    const auName = quoteIdent(`trg_${ftsName}_au`);
    stmts.push(
      `CREATE VIRTUAL TABLE IF NOT EXISTS ${quotedFts} USING fts5(${quotedField}, "_doc_id" UNINDEXED)`,
    );
    stmts.push(
      `CREATE TRIGGER IF NOT EXISTS ${aiName} AFTER INSERT ON ${quotedTable} BEGIN INSERT INTO ${quotedFts} (${quotedField}, "_doc_id") VALUES (coalesce(NEW.${quotedField}, ''), NEW."_id"); END`,
    );
    stmts.push(
      `CREATE TRIGGER IF NOT EXISTS ${adName} AFTER DELETE ON ${quotedTable} BEGIN DELETE FROM ${quotedFts} WHERE "_doc_id" = OLD."_id"; END`,
    );
    stmts.push(
      `CREATE TRIGGER IF NOT EXISTS ${auName} AFTER UPDATE ON ${quotedTable} BEGIN DELETE FROM ${quotedFts} WHERE "_doc_id" = OLD."_id"; INSERT INTO ${quotedFts} (${quotedField}, "_doc_id") VALUES (coalesce(NEW.${quotedField}, ''), NEW."_id"); END`,
    );
  }

  if (index.filterFields.length > 0) {
    const filterCols = index.filterFields.map(quoteIdent).join(", ");
    stmts.push(
      `CREATE INDEX IF NOT EXISTS ${quoteIdent(filterIdxName)} ON ${quotedTable} (${filterCols})`,
    );
  }

  return stmts;
}

function compileVectorIndexSql(
  tableName: string,
  index: VectorIndexSpec,
  dialect: SqlDialect,
): string[] {
  const stmts: string[] = [];
  const quotedTable = quoteIdent(tableName);
  const filterIdxName = `idx_${tableName}_${index.name}_filters`;

  if (dialect === "postgres") {
    const vecIdxName = `vec_${tableName}_${index.name}`;
    stmts.push(
      `CREATE INDEX IF NOT EXISTS ${quoteIdent(vecIdxName)} ON ${quotedTable} USING hnsw ((${quoteIdent(index.vectorField)}::vector(${index.dimensions})) vector_cosine_ops)`,
    );
  }

  if (index.filterFields.length > 0) {
    const filterCols = index.filterFields.map(quoteIdent).join(", ");
    stmts.push(
      `CREATE INDEX IF NOT EXISTS ${quoteIdent(filterIdxName)} ON ${quotedTable} (${filterCols})`,
    );
  }

  return stmts;
}

/**
 * Returns Postgres extension DDL required for vector and/or full-text search indexes in `snapshot`.
 */
export function compilePostgresExtensionsSql(snapshot: SchemaSnapshot): string[] {
  let hasVector = false;
  let hasSearch = false;

  for (const table of Object.values(snapshot.tables)) {
    if ((table.vectorIndexes?.length ?? 0) > 0) {
      hasVector = true;
    }
    if ((table.searchIndexes?.length ?? 0) > 0) {
      hasSearch = true;
    }
  }

  const statements: string[] = [];
  if (hasVector) {
    statements.push("CREATE EXTENSION IF NOT EXISTS vector;");
  }
  if (hasSearch) {
    statements.push("CREATE EXTENSION IF NOT EXISTS pg_trgm;");
  }
  return statements;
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
  options?: CompileSchemaSqlOptions,
): string[] {
  const statements: string[] = [];
  const tableNames = Object.keys(snapshot.tables).sort();

  for (const tableName of tableNames) {
    const table = snapshot.tables[tableName]!;
    statements.push(compileCreateTable(table, dialect));
    const pkFields = table.clustered ? getClusteredPrimaryKeyFields(table.clustered) : null;
    if (table.clustered && pkFields && shouldEmitClusteredIdIndex(table.clustered, pkFields)) {
      statements.push(compileClusteredIdIndex(table.name));
    }
    for (const index of table.indexes) {
      if (pkFields && isIndexRedundantWithClusteredPk(index, pkFields)) {
        continue;
      }
      statements.push(compileCreateIndex(table.name, index));
    }
    for (const searchIndex of table.searchIndexes ?? []) {
      statements.push(...compileSearchIndexSql(table.name, searchIndex, dialect, options));
    }
    for (const vectorIndex of table.vectorIndexes ?? []) {
      statements.push(...compileVectorIndexSql(table.name, vectorIndex, dialect));
    }
  }

  return statements;
}

export type SchemaChangeKind =
  | "create_table"
  | "add_column"
  | "create_index"
  | "create_search_index"
  | "create_vector_index"
  | "drop_table"
  | "drop_column"
  | "alter_column_type"
  | "alter_column_nullability"
  | "drop_index"
  | "alter_index"
  | "drop_search_index"
  | "alter_search_index"
  | "drop_vector_index"
  | "alter_vector_index"
  | "alter_clustered"
  | "alter_partition_by";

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
  options?: CompileSchemaSqlOptions,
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

  const emitSearchIndex = (tableName: string, searchIndex: SearchIndexSpec) => {
    changes.push({
      kind: "create_search_index",
      table: tableName,
      index: searchIndex.name,
      destructive: false,
      detail: `Create search index "${searchIndex.name}" on "${tableName}" (${searchIndex.searchField})`,
    });
    statements.push(...compileSearchIndexSql(tableName, searchIndex, dialect, options));
  };

  const emitVectorIndex = (tableName: string, vectorIndex: VectorIndexSpec) => {
    changes.push({
      kind: "create_vector_index",
      table: tableName,
      index: vectorIndex.name,
      destructive: false,
      detail: `Create vector index "${vectorIndex.name}" on "${tableName}" (${vectorIndex.vectorField}, dim=${vectorIndex.dimensions})`,
    });
    statements.push(...compileVectorIndexSql(tableName, vectorIndex, dialect));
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

      const pkFields = table.clustered ? getClusteredPrimaryKeyFields(table.clustered) : null;
      if (table.clustered && pkFields && shouldEmitClusteredIdIndex(table.clustered, pkFields)) {
        statements.push(compileClusteredIdIndex(tableName));
      }

      for (const index of table.indexes) {
        if (pkFields && isIndexRedundantWithClusteredPk(index, pkFields)) {
          continue;
        }
        changes.push({
          kind: "create_index",
          table: tableName,
          index: index.name,
          destructive: false,
          detail: `Create ${index.unique ? "unique " : ""}index "${index.name}" on "${tableName}" (${index.fields.join(", ")})`,
        });
        statements.push(compileCreateIndex(tableName, index));
      }

      for (const searchIndex of table.searchIndexes ?? []) {
        emitSearchIndex(tableName, searchIndex);
      }

      for (const vectorIndex of table.vectorIndexes ?? []) {
        emitVectorIndex(tableName, vectorIndex);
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

      const pkFields = nextTable.clustered ? getClusteredPrimaryKeyFields(nextTable.clustered) : null;
      if (nextTable.clustered && pkFields && shouldEmitClusteredIdIndex(nextTable.clustered, pkFields)) {
        statements.push(compileClusteredIdIndex(tableName));
      }

      for (const index of nextTable.indexes) {
        if (pkFields && isIndexRedundantWithClusteredPk(index, pkFields)) {
          continue;
        }
        changes.push({
          kind: "create_index",
          table: tableName,
          index: index.name,
          destructive: false,
          detail: `Create ${index.unique ? "unique " : ""}index "${index.name}" on "${tableName}" (${index.fields.join(", ")})`,
        });
        statements.push(compileCreateIndex(tableName, index));
      }

      for (const searchIndex of nextTable.searchIndexes ?? []) {
        emitSearchIndex(tableName, searchIndex);
      }

      for (const vectorIndex of nextTable.vectorIndexes ?? []) {
        emitVectorIndex(tableName, vectorIndex);
      }
      continue;
    }

    if (!clusteredSpecsMatch(prevTable.clustered, nextTable.clustered)) {
      recordDestructive({
        kind: "alter_clustered",
        table: tableName,
        destructive: true,
        detail: `Table "${tableName}" changed clustered primary key configuration; skipped automatic table rebuild.`,
      });
    }

    if (prevTable.partitionBy !== nextTable.partitionBy) {
      recordDestructive({
        kind: "alter_partition_by",
        table: tableName,
        destructive: true,
        detail: `Table "${tableName}" changed partitionBy from ${prevTable.partitionBy ? `"${prevTable.partitionBy}"` : "none"} to ${nextTable.partitionBy ? `"${nextTable.partitionBy}"` : "none"}; skipped automatic migration.`,
      });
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
    const existingPkFields = prevTable.clustered ? getClusteredPrimaryKeyFields(prevTable.clustered) : null;

    for (const nextIdx of nextTable.indexes) {
      const prevIdx = prevIndexes.get(nextIdx.name);
      if (!prevIdx) {
        if (existingPkFields && isIndexRedundantWithClusteredPk(nextIdx, existingPkFields)) {
          continue;
        }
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

    const prevSearchIndexes = new Map((prevTable.searchIndexes ?? []).map((i) => [i.name, i]));
    const nextSearchIndexes = new Map((nextTable.searchIndexes ?? []).map((i) => [i.name, i]));

    for (const nextSearch of nextTable.searchIndexes ?? []) {
      const prevSearch = prevSearchIndexes.get(nextSearch.name);
      if (!prevSearch) {
        emitSearchIndex(tableName, nextSearch);
      } else if (
        prevSearch.searchField !== nextSearch.searchField ||
        !arraysEqual(prevSearch.filterFields, nextSearch.filterFields)
      ) {
        recordDestructive({
          kind: "alter_search_index",
          table: tableName,
          index: nextSearch.name,
          destructive: true,
          detail: `Search index "${nextSearch.name}" on "${tableName}" changed definition; skipped automatic drop/recreate.`,
        });
      }
    }

    for (const prevSearch of prevTable.searchIndexes ?? []) {
      if (!nextSearchIndexes.has(prevSearch.name)) {
        recordDestructive({
          kind: "drop_search_index",
          table: tableName,
          index: prevSearch.name,
          destructive: true,
          detail: `Search index "${prevSearch.name}" on "${tableName}" was removed from schema; skipped automatic drop.`,
        });
      }
    }

    const prevVectorIndexes = new Map((prevTable.vectorIndexes ?? []).map((i) => [i.name, i]));
    const nextVectorIndexes = new Map((nextTable.vectorIndexes ?? []).map((i) => [i.name, i]));

    for (const nextVec of nextTable.vectorIndexes ?? []) {
      const prevVec = prevVectorIndexes.get(nextVec.name);
      if (!prevVec) {
        emitVectorIndex(tableName, nextVec);
      } else if (
        prevVec.vectorField !== nextVec.vectorField ||
        prevVec.dimensions !== nextVec.dimensions ||
        !arraysEqual(prevVec.filterFields, nextVec.filterFields)
      ) {
        recordDestructive({
          kind: "alter_vector_index",
          table: tableName,
          index: nextVec.name,
          destructive: true,
          detail: `Vector index "${nextVec.name}" on "${tableName}" changed definition; skipped automatic drop/recreate.`,
        });
      }
    }

    for (const prevVec of prevTable.vectorIndexes ?? []) {
      if (!nextVectorIndexes.has(prevVec.name)) {
        recordDestructive({
          kind: "drop_vector_index",
          table: tableName,
          index: prevVec.name,
          destructive: true,
          detail: `Vector index "${prevVec.name}" on "${tableName}" was removed from schema; skipped automatic drop.`,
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

// ---------------------------------------------------------------------------
// Phase 4: Schema compatibility validator & vector similarity
// ---------------------------------------------------------------------------

/**
 * Classifies forward schema compatibility between `previous` and `next` snapshots:
 * - `"safe"`: additive tables, optional/nullable columns, non-unique/search/vector indexes.
 * - `"requires_backfill"`: new required (non-optional, non-nullable) column on an existing table.
 * - `"breaking"`: dropped table/column, column type change, nullability tightening, new unique index
 *   on an existing table, or vector index dimension/field change.
 */
export function validateSchemaCompatibility(
  previous: SchemaSnapshot | null,
  next: SchemaSnapshot,
): SchemaCompatibilityReport {
  if (previous === null) {
    return {
      level: "safe",
      safe: true,
      issues: [],
      breakingChanges: [],
      backfillColumns: [],
    };
  }

  const issues: SchemaCompatibilityIssue[] = [];
  const breakingChanges: SchemaCompatibilityIssue[] = [];
  const backfillColumns: SchemaCompatibilityIssue[] = [];

  const record = (issue: SchemaCompatibilityIssue) => {
    issues.push(issue);
    if (issue.level === "breaking") {
      breakingChanges.push(issue);
    } else if (issue.level === "requires_backfill") {
      backfillColumns.push(issue);
    }
  };

  const nextTableNames = Object.keys(next.tables).sort();

  for (const tableName of nextTableNames) {
    const nextTable = next.tables[tableName]!;
    const prevTable = previous.tables[tableName];

    // New table is always safe
    if (!prevTable) {
      continue;
    }

    if (!clusteredSpecsMatch(prevTable.clustered, nextTable.clustered)) {
      record({
        level: "breaking",
        kind: "clustered_changed",
        table: tableName,
        message: `Table "${tableName}" changed clustered primary key configuration; modifying WITHOUT ROWID clustering requires recreating the table.`,
      });
    }

    if (prevTable.partitionBy !== nextTable.partitionBy) {
      record({
        level: "breaking",
        kind: "partition_changed",
        table: tableName,
        ...(nextTable.partitionBy
          ? { column: nextTable.partitionBy }
          : prevTable.partitionBy
            ? { column: prevTable.partitionBy }
            : {}),
        message: `Table "${tableName}" changed partitionBy from ${prevTable.partitionBy ? `"${prevTable.partitionBy}"` : "none"} to ${nextTable.partitionBy ? `"${nextTable.partitionBy}"` : "none"}.`,
      });
    }

    const prevCols = new Map(prevTable.columns.map((c) => [c.name, c]));
    const nextCols = new Map(nextTable.columns.map((c) => [c.name, c]));

    for (const nextCol of nextTable.columns) {
      const prevCol = prevCols.get(nextCol.name);
      if (!prevCol) {
        if (!nextCol.optional && !nextCol.nullable) {
          record({
            level: "requires_backfill",
            kind: "add_required_column",
            table: tableName,
            column: nextCol.name,
            message: `Required column "${tableName}.${nextCol.name}" added to existing table; existing rows will receive a default value until backfilled.`,
          });
        }
      } else {
        if (prevCol.sqlType !== nextCol.sqlType) {
          record({
            level: "breaking",
            kind: "alter_column_type",
            table: tableName,
            column: nextCol.name,
            message: `Column "${tableName}.${nextCol.name}" changed SQL type from ${prevCol.sqlType} to ${nextCol.sqlType}.`,
          });
        }
        const wasNullable = prevCol.optional || prevCol.nullable;
        const isNullable = nextCol.optional || nextCol.nullable;
        if (wasNullable && !isNullable) {
          record({
            level: "breaking",
            kind: "alter_column_nullability",
            table: tableName,
            column: nextCol.name,
            message: `Column "${tableName}.${nextCol.name}" changed from optional/nullable to required NOT NULL.`,
          });
        }
      }
    }

    for (const prevCol of prevTable.columns) {
      if (!nextCols.has(prevCol.name)) {
        record({
          level: "breaking",
          kind: "drop_column",
          table: tableName,
          column: prevCol.name,
          message: `Column "${tableName}.${prevCol.name}" was removed from table "${tableName}".`,
        });
      }
    }

    const prevIndexes = new Map(prevTable.indexes.map((i) => [i.name, i]));
    for (const nextIdx of nextTable.indexes) {
      const prevIdx = prevIndexes.get(nextIdx.name);
      if (!prevIdx && nextIdx.unique) {
        record({
          level: "breaking",
          kind: "add_unique_index",
          table: tableName,
          index: nextIdx.name,
          message: `Unique index "${nextIdx.name}" added on existing table "${tableName}" (${nextIdx.fields.join(", ")}) may fail if duplicate values exist.`,
        });
      } else if (prevIdx && !prevIdx.unique && nextIdx.unique) {
        record({
          level: "breaking",
          kind: "tighten_unique_index",
          table: tableName,
          index: nextIdx.name,
          message: `Index "${nextIdx.name}" on "${tableName}" changed from non-unique to unique.`,
        });
      }
    }

    const prevVectors = new Map((prevTable.vectorIndexes ?? []).map((v) => [v.name, v]));
    for (const nextVec of nextTable.vectorIndexes ?? []) {
      const prevVec = prevVectors.get(nextVec.name);
      if (prevVec && prevVec.dimensions !== nextVec.dimensions) {
        record({
          level: "breaking",
          kind: "alter_vector_dimensions",
          table: tableName,
          index: nextVec.name,
          message: `Vector index "${nextVec.name}" on "${tableName}" changed dimensions from ${prevVec.dimensions} to ${nextVec.dimensions}.`,
        });
      }
    }
  }

  const prevTableNames = Object.keys(previous.tables).sort();
  for (const prevTableName of prevTableNames) {
    if (!(prevTableName in next.tables)) {
      record({
        level: "breaking",
        kind: "drop_table",
        table: prevTableName,
        message: `Table "${prevTableName}" was removed from schema.`,
      });
    }
  }

  const level: SchemaCompatibilityLevel =
    breakingChanges.length > 0
      ? "breaking"
      : backfillColumns.length > 0
        ? "requires_backfill"
        : "safe";

  return {
    level,
    safe: breakingChanges.length === 0,
    issues,
    breakingChanges,
    backfillColumns,
  };
}

/**
 * Pure vector similarity scorer supporting `"cosine"`, `"dot"`, and `"euclidean"`
 * (negative Euclidean distance mapped to higher-is-better score).
 * Validates that both vectors are non-empty, equal length, and contain only finite numbers.
 */
export function computeVectorSimilarity(
  a: readonly number[],
  b: readonly number[],
  metric: VectorMetric = "cosine",
): number {
  if (!Array.isArray(a) || !Array.isArray(b)) {
    throw new AndromedusError("invalid", "Vector similarity requires array inputs.");
  }
  if (a.length === 0 || b.length === 0) {
    throw new AndromedusError("invalid", "Vector similarity requires non-empty vectors.");
  }
  if (a.length !== b.length) {
    throw new AndromedusError(
      "invalid",
      `Vector dimension mismatch: expected ${a.length}, got ${b.length}.`,
    );
  }

  let dot = 0;
  let normA = 0;
  let normB = 0;
  let sumSqDiff = 0;

  for (let i = 0; i < a.length; i++) {
    const va = a[i];
    const vb = b[i];
    if (typeof va !== "number" || !Number.isFinite(va)) {
      throw new AndromedusError(
        "invalid",
        `Vector "a" contains non-finite value at index ${i}.`,
      );
    }
    if (typeof vb !== "number" || !Number.isFinite(vb)) {
      throw new AndromedusError(
        "invalid",
        `Vector "b" contains non-finite value at index ${i}.`,
      );
    }
    dot += va * vb;
    normA += va * va;
    normB += vb * vb;
    const diff = va - vb;
    sumSqDiff += diff * diff;
  }

  switch (metric) {
    case "cosine": {
      if (normA === 0 || normB === 0) return 0;
      return dot / (Math.sqrt(normA) * Math.sqrt(normB));
    }
    case "dot":
      return dot;
    case "euclidean": {
      const dist = Math.sqrt(sumSqDiff);
      return dist === 0 ? 0 : -dist;
    }
    default:
      throw new AndromedusError(
        "invalid",
        `Unsupported vector similarity metric "${String(metric)}".`,
      );
  }
}
