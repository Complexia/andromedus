import { AndromedusError } from "./types.js";

// ---------------------------------------------------------------------------
// Standard Schema v1 (https://standardschema.dev)
// ---------------------------------------------------------------------------

export interface StandardSchemaPathSegment {
  readonly key: PropertyKey;
}

export interface StandardSchemaIssue {
  readonly message: string;
  readonly path?: ReadonlyArray<PropertyKey | StandardSchemaPathSegment> | undefined;
}

export type StandardSchemaResult<Output> =
  | { readonly value: Output; readonly issues?: undefined }
  | { readonly issues: ReadonlyArray<StandardSchemaIssue> };

export interface StandardSchemaV1<Input = unknown, Output = Input> {
  readonly "~standard": {
    readonly version: 1;
    readonly vendor: string;
    readonly validate: (
      value: unknown,
    ) => StandardSchemaResult<Output> | Promise<StandardSchemaResult<Output>>;
    readonly types?: {
      readonly input: Input;
      readonly output: Output;
    };
  };
}

// ---------------------------------------------------------------------------
// Core validator & ID types
// ---------------------------------------------------------------------------

export type Id<TableName extends string = string> = string & {
  readonly __tableName: TableName;
};

export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonValue[] | { [key: string]: JsonValue };

export type SqlColumnType = "TEXT" | "REAL" | "INTEGER" | "BOOLEAN" | "JSON";

export type ValidatorKind =
  | "string"
  | "number"
  | "int"
  | "boolean"
  | "null"
  | "literal"
  | "id"
  | "array"
  | "object"
  | "record"
  | "optional"
  | "nullable"
  | "union"
  | "json"
  | "any";

export interface ValidationIssue {
  path: string;
  message: string;
}

export type SafeParseResult<T> =
  | { ok: true; value: T }
  | { ok: false; issues: ValidationIssue[] };

export const VALIDATOR_SYMBOL: unique symbol = Symbol.for("andromedus.validator") as never;

export interface Validator<T, Optional extends boolean = false>
  extends StandardSchemaV1<T, T> {
  readonly [VALIDATOR_SYMBOL]: true;
  readonly _type: T;
  readonly _optional: Optional;
  readonly kind: ValidatorKind;
  readonly sqlType: SqlColumnType;
  readonly nullable: boolean;
  readonly metadata?: Record<string, unknown>;
  parse(value: unknown, path?: string): T;
  safeParse(value: unknown, path?: string): SafeParseResult<T>;
  toJsonSchema(): Record<string, unknown>;
}

export type ValidatorShape = Record<string, Validator<any, boolean>>;

export type ArgsValidator =
  | ValidatorShape
  | Validator<Record<string, unknown>, boolean>
  | StandardSchemaV1<any, Record<string, unknown>>;

// ---------------------------------------------------------------------------
// Type-level inference utilities
// ---------------------------------------------------------------------------

export type Simplify<T> = { [K in keyof T]: T[K] } & {};

export type OptionalKeys<Shape extends ValidatorShape> = {
  [K in keyof Shape]: Shape[K] extends Validator<any, true> ? K : never;
}[keyof Shape];

export type RequiredKeys<Shape extends ValidatorShape> = Exclude<
  keyof Shape,
  OptionalKeys<Shape>
>;

export type InferShape<Shape extends ValidatorShape> = Simplify<
  {
    [K in RequiredKeys<Shape>]: Shape[K]["_type"];
  } & {
    [K in OptionalKeys<Shape>]?: Shape[K]["_type"];
  }
>;

export type Infer<T> =
  T extends Validator<infer Out, any>
    ? Out
    : T extends StandardSchemaV1<any, infer Out>
      ? Out
      : T extends ValidatorShape
        ? InferShape<T>
        : never;

export type InferInput<T> =
  T extends Validator<infer In, any>
    ? In
    : T extends StandardSchemaV1<infer In, any>
      ? In
      : T extends ValidatorShape
        ? InferShape<T>
        : never;

// ---------------------------------------------------------------------------
// Type guards
// ---------------------------------------------------------------------------

export function isValidator(value: unknown): value is Validator<any, boolean> {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as Record<PropertyKey, unknown>)[VALIDATOR_SYMBOL] === true
  );
}

export function isStandardSchema(value: unknown): value is StandardSchemaV1<any, any> {
  if (typeof value !== "object" || value === null) return false;
  const std = (value as Record<string, unknown>)["~standard"];
  return (
    typeof std === "object" &&
    std !== null &&
    (std as Record<string, unknown>).version === 1 &&
    typeof (std as Record<string, unknown>).validate === "function"
  );
}

export function isValidatorShape(value: unknown): value is ValidatorShape {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  if (isValidator(value) || isStandardSchema(value)) {
    return false;
  }
  for (const val of Object.values(value)) {
    if (!isValidator(val)) {
      return false;
    }
  }
  return true;
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

function joinPath(base: string, segment: string | number): string {
  const seg = String(segment);
  if (!base) return seg;
  return `${base}.${seg}`;
}

function formatIssueSummary(issues: readonly ValidationIssue[], prefix = "Validation failed"): string {
  if (issues.length === 0) return prefix;
  const parts = issues.slice(0, 5).map((issue) =>
    issue.path ? `${issue.path}: ${issue.message}` : issue.message,
  );
  const suffix = issues.length > 5 ? ` (+${issues.length - 5} more)` : "";
  return `${prefix}: ${parts.join("; ")}${suffix}`;
}

function normalizeStandardSchemaIssues(
  issues: ReadonlyArray<StandardSchemaIssue>,
  basePath = "",
): ValidationIssue[] {
  return issues.map((issue) => {
    const segs = issue.path
      ? issue.path.map((seg) =>
          typeof seg === "object" && seg !== null && "key" in seg
            ? String(seg.key)
            : String(seg),
        )
      : [];
    const relPath = segs.join(".");
    const fullPath = basePath ? (relPath ? `${basePath}.${relPath}` : basePath) : relPath;
    return {
      path: fullPath,
      message: issue.message,
    };
  });
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function validateJsonValue(
  value: unknown,
  path: string,
  seen: Set<unknown>,
): ValidationIssue[] {
  if (value === null || typeof value === "boolean" || typeof value === "string") {
    return [];
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      return [{ path, message: "Expected finite JSON number" }];
    }
    return [];
  }
  if (Array.isArray(value)) {
    if (seen.has(value)) {
      return [{ path, message: "Circular reference in JSON value" }];
    }
    seen.add(value);
    const issues: ValidationIssue[] = [];
    for (let i = 0; i < value.length; i++) {
      issues.push(...validateJsonValue(value[i], joinPath(path, i), seen));
    }
    seen.delete(value);
    return issues;
  }
  if (isPlainObject(value)) {
    if (seen.has(value)) {
      return [{ path, message: "Circular reference in JSON value" }];
    }
    seen.add(value);
    const issues: ValidationIssue[] = [];
    for (const [k, val] of Object.entries(value)) {
      issues.push(...validateJsonValue(val, joinPath(path, k), seen));
    }
    seen.delete(value);
    return issues;
  }
  return [{ path, message: `Expected valid JSON value, got ${typeof value}` }];
}

function createValidator<T, Optional extends boolean = false>(config: {
  kind: ValidatorKind;
  sqlType: SqlColumnType;
  nullable: boolean;
  optional: Optional;
  metadata?: Record<string, unknown>;
  validate: (value: unknown, path: string) => SafeParseResult<T>;
  toJsonSchema: () => Record<string, unknown>;
}): Validator<T, Optional> {
  const safeParse = (value: unknown, path = ""): SafeParseResult<T> =>
    config.validate(value, path);

  const parse = (value: unknown, path = ""): T => {
    const res = safeParse(value, path);
    if (!res.ok) {
      throw new AndromedusError("invalid", formatIssueSummary(res.issues), {
        details: { issues: res.issues },
      });
    }
    return res.value;
  };

  const validator: Validator<T, Optional> = {
    [VALIDATOR_SYMBOL]: true,
    _type: undefined as unknown as T,
    _optional: config.optional,
    kind: config.kind,
    sqlType: config.sqlType,
    nullable: config.nullable,
    ...(config.metadata !== undefined ? { metadata: config.metadata } : {}),
    parse,
    safeParse,
    toJsonSchema: config.toJsonSchema,
    "~standard": {
      version: 1,
      vendor: "andromedus",
      validate(value: unknown): StandardSchemaResult<T> {
        const res = safeParse(value);
        if (res.ok) {
          return { value: res.value };
        }
        return {
          issues: res.issues.map((issue) => ({
            message: issue.message,
            path: issue.path ? issue.path.split(".") : undefined,
          })),
        };
      },
    },
  };

  return Object.freeze(validator);
}

// ---------------------------------------------------------------------------
// Validator builders (`v`)
// ---------------------------------------------------------------------------

function stringValidator(): Validator<string, false> {
  return createValidator<string, false>({
    kind: "string",
    sqlType: "TEXT",
    nullable: false,
    optional: false,
    validate(value, path) {
      if (typeof value !== "string") {
        return { ok: false, issues: [{ path, message: `Expected string, got ${describeType(value)}` }] };
      }
      return { ok: true, value };
    },
    toJsonSchema: () => ({ type: "string" }),
  });
}

function numberValidator(): Validator<number, false> {
  return createValidator<number, false>({
    kind: "number",
    sqlType: "REAL",
    nullable: false,
    optional: false,
    validate(value, path) {
      if (typeof value !== "number" || !Number.isFinite(value)) {
        return {
          ok: false,
          issues: [{ path, message: `Expected finite number, got ${describeValue(value)}` }],
        };
      }
      return { ok: true, value };
    },
    toJsonSchema: () => ({ type: "number" }),
  });
}

function intValidator(): Validator<number, false> {
  return createValidator<number, false>({
    kind: "int",
    sqlType: "INTEGER",
    nullable: false,
    optional: false,
    validate(value, path) {
      if (typeof value !== "number" || !Number.isInteger(value)) {
        return {
          ok: false,
          issues: [{ path, message: `Expected integer, got ${describeValue(value)}` }],
        };
      }
      return { ok: true, value };
    },
    toJsonSchema: () => ({ type: "integer" }),
  });
}

function booleanValidator(): Validator<boolean, false> {
  return createValidator<boolean, false>({
    kind: "boolean",
    sqlType: "BOOLEAN",
    nullable: false,
    optional: false,
    validate(value, path) {
      if (typeof value !== "boolean") {
        return { ok: false, issues: [{ path, message: `Expected boolean, got ${describeType(value)}` }] };
      }
      return { ok: true, value };
    },
    toJsonSchema: () => ({ type: "boolean" }),
  });
}

function nullValidator(): Validator<null, false> {
  return createValidator<null, false>({
    kind: "null",
    sqlType: "TEXT",
    nullable: true,
    optional: false,
    validate(value, path) {
      if (value !== null) {
        return { ok: false, issues: [{ path, message: `Expected null, got ${describeType(value)}` }] };
      }
      return { ok: true, value: null };
    },
    toJsonSchema: () => ({ type: "null" }),
  });
}

function literalValidator<T extends string | number | boolean>(expected: T): Validator<T, false> {
  if (typeof expected === "number" && !Number.isFinite(expected)) {
    throw new AndromedusError("invalid", "v.literal() does not accept NaN or Infinity.");
  }
  const sqlType: SqlColumnType =
    typeof expected === "string"
      ? "TEXT"
      : typeof expected === "boolean"
        ? "BOOLEAN"
        : Number.isInteger(expected)
          ? "INTEGER"
          : "REAL";

  return createValidator<T, false>({
    kind: "literal",
    sqlType,
    nullable: false,
    optional: false,
    metadata: { value: expected, values: [expected] },
    validate(value, path) {
      if (value !== expected) {
        return {
          ok: false,
          issues: [
            {
              path,
              message: `Expected literal ${JSON.stringify(expected)}, got ${describeValue(value)}`,
            },
          ],
        };
      }
      return { ok: true, value: value as T };
    },
    toJsonSchema: () => ({ const: expected }),
  });
}

function idValidator<TableName extends string>(tableName: TableName): Validator<Id<TableName>, false> {
  if (typeof tableName !== "string" || tableName.trim().length === 0) {
    throw new AndromedusError("invalid", "v.id() requires a non-empty table name.");
  }
  return createValidator<Id<TableName>, false>({
    kind: "id",
    sqlType: "TEXT",
    nullable: false,
    optional: false,
    metadata: { table: tableName },
    validate(value, path) {
      if (typeof value !== "string" || value.length === 0) {
        return {
          ok: false,
          issues: [
            {
              path,
              message: `Expected non-empty ID string for table "${tableName}", got ${describeValue(value)}`,
            },
          ],
        };
      }
      return { ok: true, value: value as Id<TableName> };
    },
    toJsonSchema: () => ({
      type: "string",
      minLength: 1,
      "x-andromedus-id": tableName,
    }),
  });
}

function arrayValidator<V extends Validator<any, any>>(item: V): Validator<V["_type"][], false> {
  return createValidator<V["_type"][], false>({
    kind: "array",
    sqlType: "JSON",
    nullable: false,
    optional: false,
    metadata: { items: item },
    validate(value, path) {
      if (!Array.isArray(value)) {
        return { ok: false, issues: [{ path, message: `Expected array, got ${describeType(value)}` }] };
      }
      const out: V["_type"][] = [];
      const issues: ValidationIssue[] = [];
      for (let i = 0; i < value.length; i++) {
        const res = item.safeParse(value[i], joinPath(path, i));
        if (res.ok) {
          out.push(res.value);
        } else {
          issues.push(...res.issues);
        }
      }
      if (issues.length > 0) {
        return { ok: false, issues };
      }
      return { ok: true, value: out };
    },
    toJsonSchema: () => ({
      type: "array",
      items: item.toJsonSchema(),
    }),
  });
}

function objectValidator<Shape extends ValidatorShape>(
  fields: Shape,
): Validator<InferShape<Shape>, false> {
  const entries = Object.entries(fields);
  return createValidator<InferShape<Shape>, false>({
    kind: "object",
    sqlType: "JSON",
    nullable: false,
    optional: false,
    metadata: { fields },
    validate(value, path) {
      if (typeof value !== "object" || value === null || Array.isArray(value)) {
        return { ok: false, issues: [{ path, message: `Expected object, got ${describeType(value)}` }] };
      }
      const obj = value as Record<string, unknown>;
      const out: Record<string, unknown> = {};
      const issues: ValidationIssue[] = [];

      for (const [key, fieldValidator] of entries) {
        const hasOwn = Object.prototype.hasOwnProperty.call(obj, key);
        const raw = hasOwn ? obj[key] : undefined;
        const res = fieldValidator.safeParse(raw, joinPath(path, key));
        if (res.ok) {
          if (res.value !== undefined) {
            out[key] = res.value;
          }
        } else {
          issues.push(...res.issues);
        }
      }

      if (issues.length > 0) {
        return { ok: false, issues };
      }
      return { ok: true, value: out as InferShape<Shape> };
    },
    toJsonSchema: () => {
      const properties: Record<string, unknown> = {};
      const required: string[] = [];
      for (const [key, fieldValidator] of entries) {
        properties[key] = fieldValidator.toJsonSchema();
        if (!fieldValidator._optional) {
          required.push(key);
        }
      }
      return {
        type: "object",
        properties,
        ...(required.length > 0 ? { required } : {}),
        additionalProperties: false,
      };
    },
  });
}

function recordValidator<V extends Validator<any, any>>(
  valueValidator: V,
): Validator<Record<string, V["_type"]>, false> {
  return createValidator<Record<string, V["_type"]>, false>({
    kind: "record",
    sqlType: "JSON",
    nullable: false,
    optional: false,
    metadata: { values: valueValidator },
    validate(value, path) {
      if (typeof value !== "object" || value === null || Array.isArray(value)) {
        return { ok: false, issues: [{ path, message: `Expected record object, got ${describeType(value)}` }] };
      }
      const out: Record<string, V["_type"]> = {};
      const issues: ValidationIssue[] = [];
      for (const [key, raw] of Object.entries(value as Record<string, unknown>)) {
        if (key === "__proto__" || key === "constructor" || key === "prototype") {
          continue;
        }
        const res = valueValidator.safeParse(raw, joinPath(path, key));
        if (res.ok) {
          out[key] = res.value;
        } else {
          issues.push(...res.issues);
        }
      }
      if (issues.length > 0) {
        return { ok: false, issues };
      }
      return { ok: true, value: out };
    },
    toJsonSchema: () => ({
      type: "object",
      additionalProperties: valueValidator.toJsonSchema(),
    }),
  });
}

function optionalValidator<V extends Validator<any, any>>(
  inner: V,
): Validator<V["_type"] | undefined, true> {
  return createValidator<V["_type"] | undefined, true>({
    kind: "optional",
    sqlType: inner.sqlType,
    nullable: inner.nullable,
    optional: true,
    metadata: { inner },
    validate(value, path) {
      if (value === undefined) {
        return { ok: true, value: undefined };
      }
      return inner.safeParse(value, path);
    },
    toJsonSchema: () => inner.toJsonSchema(),
  });
}

function nullableValidator<V extends Validator<any, any>>(
  inner: V,
): Validator<V["_type"] | null, V["_optional"]> {
  return createValidator<V["_type"] | null, V["_optional"]>({
    kind: "nullable",
    sqlType: inner.sqlType,
    nullable: true,
    optional: inner._optional,
    metadata: { inner },
    validate(value, path) {
      if (value === null) {
        return { ok: true, value: null };
      }
      return inner.safeParse(value, path);
    },
    toJsonSchema: () => ({
      anyOf: [inner.toJsonSchema(), { type: "null" }],
    }),
  });
}

type UnionOptional<Options extends readonly Validator<any, any>[]> =
  Extract<Options[number]["_optional"], true> extends never ? false : true;

function inferUnionSqlType(options: readonly Validator<any, any>[]): SqlColumnType {
  const nonNull = options.filter((opt) => opt.kind !== "null");
  if (nonNull.length === 0) return "TEXT";
  const types = new Set(nonNull.map((opt) => opt.sqlType));
  if (types.size === 1) {
    return nonNull[0]!.sqlType;
  }
  if (types.size === 2 && types.has("INTEGER") && types.has("REAL")) {
    return "REAL";
  }
  return "JSON";
}

function unionValidator<const Options extends readonly Validator<any, any>[]>(
  ...options: Options
): Validator<Options[number]["_type"], UnionOptional<Options>> {
  if (options.length === 0) {
    throw new AndromedusError("invalid", "v.union() requires at least one validator option.");
  }
  const nullable = options.some((opt) => opt.nullable || opt.kind === "null");
  const optional = options.some((opt) => opt._optional) as UnionOptional<Options>;
  const sqlType = inferUnionSqlType(options);

  return createValidator<Options[number]["_type"], UnionOptional<Options>>({
    kind: "union",
    sqlType,
    nullable,
    optional,
    metadata: { options },
    validate(value, path) {
      for (const option of options) {
        const res = option.safeParse(value, path);
        if (res.ok) {
          return res;
        }
      }
      return {
        ok: false,
        issues: [
          {
            path,
            message: `Value did not match any union variant (${options.map((o) => o.kind).join(" | ")})`,
          },
        ],
      };
    },
    toJsonSchema: () => ({
      anyOf: options.map((opt) => opt.toJsonSchema()),
    }),
  });
}

function jsonValidator(): Validator<JsonValue, false> {
  return createValidator<JsonValue, false>({
    kind: "json",
    sqlType: "JSON",
    nullable: true,
    optional: false,
    validate(value, path) {
      const issues = validateJsonValue(value, path, new Set());
      if (issues.length > 0) {
        return { ok: false, issues };
      }
      return { ok: true, value: value as JsonValue };
    },
    toJsonSchema: () => ({}),
  });
}

function anyValidator(): Validator<any, false> {
  return createValidator<any, false>({
    kind: "any",
    sqlType: "JSON",
    nullable: true,
    optional: false,
    validate(value) {
      return { ok: true, value };
    },
    toJsonSchema: () => ({}),
  });
}

function describeType(value: unknown): string {
  if (value === null) return "null";
  if (Array.isArray(value)) return "array";
  return typeof value;
}

function describeValue(value: unknown): string {
  if (typeof value === "number" && !Number.isFinite(value)) {
    return String(value);
  }
  if (value === undefined) return "undefined";
  if (typeof value === "string") return JSON.stringify(value);
  if (typeof value === "number" || typeof value === "boolean" || value === null) {
    return String(value);
  }
  return describeType(value);
}

export const v = {
  string: stringValidator,
  number: numberValidator,
  int: intValidator,
  boolean: booleanValidator,
  null: nullValidator,
  literal: literalValidator,
  id: idValidator,
  array: arrayValidator,
  object: objectValidator,
  record: recordValidator,
  optional: optionalValidator,
  nullable: nullableValidator,
  union: unionValidator,
  json: jsonValidator,
  any: anyValidator,
} as const;

// ---------------------------------------------------------------------------
// Args & return validation helpers (sync & async Standard Schema support)
// ---------------------------------------------------------------------------

function normalizeRawArgs(rawInput: unknown): unknown {
  if (rawInput === undefined || rawInput === null) {
    return {};
  }
  return rawInput;
}

function isPromiseLike<T = unknown>(value: unknown): value is PromiseLike<T> {
  return (
    (typeof value === "object" || typeof value === "function") &&
    value !== null &&
    typeof (value as { then?: unknown }).then === "function"
  );
}

const compiledValidatorShapes = new WeakMap<ValidatorShape, Validator<Record<string, unknown>>>();

function compileValidatorShape(shape: ValidatorShape): Validator<Record<string, unknown>> {
  let cached = compiledValidatorShapes.get(shape);
  if (!cached) {
    cached = v.object(shape);
    compiledValidatorShapes.set(shape, cached);
  }
  return cached;
}

export async function validateArgs<V extends ArgsValidator>(
  validator: V,
  rawInput: unknown,
): Promise<Infer<V>>;
export async function validateArgs(
  validator: undefined,
  rawInput: unknown,
): Promise<Record<string, unknown>>;
export async function validateArgs(
  validator: ArgsValidator | undefined,
  rawInput: unknown,
): Promise<Record<string, unknown>> {
  if (validator === undefined) {
    const normalized = normalizeRawArgs(rawInput);
    if (typeof normalized !== "object" || normalized === null || Array.isArray(normalized)) {
      throw new AndromedusError("invalid", `Expected arguments object, got ${describeType(rawInput)}`, {
        details: { issues: [{ path: "", message: `Expected object, got ${describeType(rawInput)}` }] },
      });
    }
    return normalized as Record<string, unknown>;
  }

  if (isValidator(validator)) {
    const input = rawInput === undefined ? {} : rawInput;
    const res = validator.safeParse(input);
    if (!res.ok) {
      throw new AndromedusError("invalid", formatIssueSummary(res.issues, "Invalid arguments"), {
        details: { issues: res.issues },
      });
    }
    return res.value as Record<string, unknown>;
  }

  if (isStandardSchema(validator)) {
    const input = rawInput === undefined ? {} : rawInput;
    const result = await validator["~standard"].validate(input);
    if (result.issues && result.issues.length > 0) {
      const issues = normalizeStandardSchemaIssues(result.issues);
      throw new AndromedusError("invalid", formatIssueSummary(issues, "Invalid arguments"), {
        details: { issues },
      });
    }
    return (result as { value: Record<string, unknown> }).value;
  }

  if (isValidatorShape(validator)) {
    const input = rawInput === undefined ? {} : rawInput;
    const objValidator = compileValidatorShape(validator);
    const res = objValidator.safeParse(input);
    if (!res.ok) {
      throw new AndromedusError("invalid", formatIssueSummary(res.issues, "Invalid arguments"), {
        details: { issues: res.issues },
      });
    }
    return res.value as Record<string, unknown>;
  }

  throw new AndromedusError("invalid", "Unsupported args validator.");
}

export function validateArgsSync<V extends ArgsValidator>(
  validator: V,
  rawInput: unknown,
): Infer<V>;
export function validateArgsSync(
  validator: undefined,
  rawInput: unknown,
): Record<string, unknown>;
export function validateArgsSync(
  validator: ArgsValidator | undefined,
  rawInput: unknown,
): Record<string, unknown> {
  if (validator === undefined) {
    const normalized = normalizeRawArgs(rawInput);
    if (typeof normalized !== "object" || normalized === null || Array.isArray(normalized)) {
      throw new AndromedusError("invalid", `Expected arguments object, got ${describeType(rawInput)}`, {
        details: { issues: [{ path: "", message: `Expected object, got ${describeType(rawInput)}` }] },
      });
    }
    return normalized as Record<string, unknown>;
  }

  if (isValidator(validator)) {
    const input = rawInput === undefined ? {} : rawInput;
    const res = validator.safeParse(input);
    if (!res.ok) {
      throw new AndromedusError("invalid", formatIssueSummary(res.issues, "Invalid arguments"), {
        details: { issues: res.issues },
      });
    }
    return res.value as Record<string, unknown>;
  }

  if (isStandardSchema(validator)) {
    const input = rawInput === undefined ? {} : rawInput;
    const result = validator["~standard"].validate(input);
    if (isPromiseLike(result)) {
      throw new AndromedusError(
        "invalid",
        "Async Standard Schema validator cannot be evaluated synchronously; use validateArgs().",
      );
    }
    if (result.issues && result.issues.length > 0) {
      const issues = normalizeStandardSchemaIssues(result.issues);
      throw new AndromedusError("invalid", formatIssueSummary(issues, "Invalid arguments"), {
        details: { issues },
      });
    }
    return (result as { value: Record<string, unknown> }).value;
  }

  if (isValidatorShape(validator)) {
    const input = rawInput === undefined ? {} : rawInput;
    const objValidator = compileValidatorShape(validator);
    const res = objValidator.safeParse(input);
    if (!res.ok) {
      throw new AndromedusError("invalid", formatIssueSummary(res.issues, "Invalid arguments"), {
        details: { issues: res.issues },
      });
    }
    return res.value as Record<string, unknown>;
  }

  throw new AndromedusError("invalid", "Unsupported args validator.");
}

export async function validateReturn<V extends Validator<any, any> | StandardSchemaV1<any, any>>(
  validator: V,
  rawOutput: unknown,
): Promise<Infer<V>>;
export async function validateReturn<T = unknown>(
  validator: undefined,
  rawOutput: T,
): Promise<T>;
export async function validateReturn(
  validator: Validator<any, any> | StandardSchemaV1<any, any> | undefined,
  rawOutput: unknown,
): Promise<unknown> {
  if (validator === undefined) {
    return rawOutput;
  }

  if (isValidator(validator)) {
    const res = validator.safeParse(rawOutput);
    if (!res.ok) {
      throw new AndromedusError("invalid", formatIssueSummary(res.issues, "Invalid return value"), {
        details: { issues: res.issues },
      });
    }
    return res.value;
  }

  if (isStandardSchema(validator)) {
    const result = await validator["~standard"].validate(rawOutput);
    if (result.issues && result.issues.length > 0) {
      const issues = normalizeStandardSchemaIssues(result.issues);
      throw new AndromedusError("invalid", formatIssueSummary(issues, "Invalid return value"), {
        details: { issues },
      });
    }
    return (result as { value: unknown }).value;
  }

  throw new AndromedusError("invalid", "Unsupported return validator.");
}

export function validatorToJsonSchema(
  validator: ArgsValidator | Validator<any, any> | StandardSchemaV1<any, any> | undefined,
): Record<string, unknown> {
  if (validator === undefined) {
    return { type: "object", properties: {}, additionalProperties: true };
  }
  if (isValidator(validator)) {
    return validator.toJsonSchema();
  }
  if (isStandardSchema(validator)) {
    return {
      type: "object",
      "x-standard-schema": validator["~standard"].vendor,
    };
  }
  if (isValidatorShape(validator)) {
    return v.object(validator).toJsonSchema();
  }
  return {};
}
