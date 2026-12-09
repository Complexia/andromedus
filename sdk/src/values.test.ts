import { describe, expect, test } from "bun:test";
import { AndromedusError } from "./types.js";
import {
  isStandardSchema,
  isValidator,
  v,
  validateArgs,
  validateArgsSync,
  validateReturn,
  validatorToJsonSchema,
  type Id,
  type Infer,
  type StandardSchemaV1,
} from "./values.js";

// Compile-time type assertion helper
type AssertEqual<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
  ? true
  : false;
const assertType = <T extends true>(_v?: T) => {};

describe("values: primitive & composite validators", () => {
  test("v.string, v.number, v.int, v.boolean, v.null", () => {
    expect(v.string().parse("hello")).toBe("hello");
    expect(v.string().sqlType).toBe("TEXT");
    expect(() => v.string().parse(42)).toThrow(AndromedusError);

    expect(v.number().parse(3.14)).toBe(3.14);
    expect(v.number().sqlType).toBe("REAL");
    expect(v.number().safeParse(Number.NaN).ok).toBe(false);
    expect(v.number().safeParse(Number.POSITIVE_INFINITY).ok).toBe(false);
    expect(v.number().safeParse(Number.NEGATIVE_INFINITY).ok).toBe(false);

    expect(v.int().parse(42)).toBe(42);
    expect(v.int().parse(-10)).toBe(-10);
    expect(v.int().sqlType).toBe("INTEGER");
    expect(v.int().safeParse(3.14).ok).toBe(false);
    expect(v.int().safeParse(Number.NaN).ok).toBe(false);

    expect(v.boolean().parse(true)).toBe(true);
    expect(v.boolean().sqlType).toBe("BOOLEAN");
    expect(v.boolean().safeParse("true").ok).toBe(false);

    expect(v.null().parse(null)).toBeNull();
    expect(v.null().nullable).toBe(true);
    expect(v.null().sqlType).toBe("TEXT");
    expect(v.null().safeParse(undefined).ok).toBe(false);
  });

  test("v.literal and v.id", () => {
    const status = v.literal("active");
    expect(status.parse("active")).toBe("active");
    expect(status.sqlType).toBe("TEXT");
    expect(status.metadata).toEqual({ value: "active", values: ["active"] });
    expect(status.safeParse("inactive").ok).toBe(false);
    expect(status.toJsonSchema()).toEqual({ const: "active" });

    expect(v.literal(1).sqlType).toBe("INTEGER");
    expect(v.literal(1.5).sqlType).toBe("REAL");
    expect(v.literal(true).sqlType).toBe("BOOLEAN");
    expect(() => v.literal(Number.NaN)).toThrow(AndromedusError);

    const userId = v.id("users");
    const parsedId = userId.parse("usr_123");
    assertType<AssertEqual<typeof parsedId, Id<"users">>>(true);
    expect(parsedId).toBe("usr_123" as Id<"users">);
    expect(userId.sqlType).toBe("TEXT");
    expect(userId.metadata).toEqual({ table: "users" });
    expect(userId.safeParse("").ok).toBe(false);
    expect(userId.safeParse(123).ok).toBe(false);
    expect(() => v.id("")).toThrow(AndromedusError);
  });

  test("v.array, v.object, v.record, v.optional, v.nullable, v.union", () => {
    const schema = v.object({
      title: v.string(),
      tags: v.array(v.string()),
      priority: v.optional(v.int()),
      assignee: v.nullable(v.id("users")),
      status: v.union(v.literal("todo"), v.literal("done")),
      meta: v.optional(v.record(v.number())),
    });

    type TaskInput = Infer<typeof schema>;
    assertType<
      AssertEqual<
        TaskInput,
        {
          title: string;
          tags: string[];
          assignee: Id<"users"> | null;
          status: "todo" | "done";
          priority?: number | undefined;
          meta?: Record<string, number> | undefined;
        }
      >
    >(true);

    const parsed = schema.parse({
      title: "Ship Phase 2",
      tags: ["sdk", "schema"],
      assignee: null,
      status: "todo",
      extraIgnored: "should strip",
    });
    expect(parsed).toEqual({
      title: "Ship Phase 2",
      tags: ["sdk", "schema"],
      assignee: null,
      status: "todo",
    });

    // Nested error paths
    const bad = schema.safeParse({
      title: "Bad",
      tags: ["ok", 123],
      assignee: "",
      status: "unknown",
      meta: { a: Number.NaN },
    });
    expect(bad.ok).toBe(false);
    if (!bad.ok) {
      expect(bad.issues.map((i) => i.path)).toEqual([
        "tags.1",
        "assignee",
        "status",
        "meta.a",
      ]);
    }

    // Union SQL type inference
    const strUnion = v.union(v.literal("a"), v.literal("b"));
    expect(strUnion.sqlType).toBe("TEXT");
    expect(strUnion.nullable).toBe(false);

    const nullableNum = v.union(v.int(), v.number(), v.null());
    expect(nullableNum.sqlType).toBe("REAL");
    expect(nullableNum.nullable).toBe(true);

    const mixedUnion = v.union(v.string(), v.int());
    expect(mixedUnion.sqlType).toBe("JSON");

    expect(() => v.union()).toThrow(AndromedusError);
  });

  test("v.json and v.any", () => {
    const j = v.json();
    expect(j.sqlType).toBe("JSON");
    expect(j.nullable).toBe(true);
    expect(j.parse({ a: [1, true, null, "ok"] })).toEqual({ a: [1, true, null, "ok"] });
    expect(j.parse(null)).toBeNull();
    expect(j.safeParse(undefined).ok).toBe(false);
    expect(j.safeParse({ fn: () => {} }).ok).toBe(false);
    expect(j.safeParse({ n: Number.NaN }).ok).toBe(false);

    const circular: Record<string, unknown> = {};
    circular.self = circular;
    expect(j.safeParse(circular).ok).toBe(false);

    const a = v.any();
    expect(a.parse(undefined)).toBeUndefined();
    expect(a.parse(Symbol("x"))).toBeTypeOf("symbol");
  });

  test("parse throws AndromedusError with structured details.issues", () => {
    const obj = v.object({ name: v.string(), count: v.int() });
    try {
      obj.parse({ name: 10, count: 1.5 });
      throw new Error("expected throw");
    } catch (err) {
      expect(err).toBeInstanceOf(AndromedusError);
      const ae = err as AndromedusError;
      expect(ae.code).toBe("invalid");
      expect(ae.status).toBe(400);
      expect(ae.details).toEqual({
        issues: [
          { path: "name", message: expect.any(String) },
          { path: "count", message: expect.any(String) },
        ],
      });
    }
  });

  test("toJsonSchema output for manifest & CLI introspection", () => {
    const shape = {
      id: v.id("tasks"),
      title: v.string(),
      done: v.optional(v.boolean()),
      score: v.nullable(v.number()),
    };
    const jsonSchema = validatorToJsonSchema(shape);
    expect(jsonSchema).toEqual({
      type: "object",
      properties: {
        id: { type: "string", minLength: 1, "x-andromedus-id": "tasks" },
        title: { type: "string" },
        done: { type: "boolean" },
        score: { anyOf: [{ type: "number" }, { type: "null" }] },
      },
      required: ["id", "title", "score"],
      additionalProperties: false,
    });
  });
});

describe("values: Standard Schema v1 interoperability & Infer<T>", () => {
  test("built-in v validators implement Standard Schema v1", () => {
    const userValidator = v.object({
      name: v.string(),
      age: v.optional(v.int()),
    });

    expect(isValidator(userValidator)).toBe(true);
    expect(isStandardSchema(userValidator)).toBe(true);
    expect(userValidator["~standard"].version).toBe(1);
    expect(userValidator["~standard"].vendor).toBe("andromedus");

    const ok = userValidator["~standard"].validate({ name: "Ada" });
    expect(ok).toEqual({ value: { name: "Ada" } });

    const fail = userValidator["~standard"].validate({ name: 123, age: "bad" });
    expect("issues" in fail && fail.issues?.length).toBe(2);
    if ("issues" in fail && fail.issues) {
      expect(fail.issues[0]?.path).toEqual(["name"]);
      expect(fail.issues[1]?.path).toEqual(["age"]);
    }
  });

  test("Infer works on ValidatorShape, Validator, and external StandardSchemaV1", () => {
    const shape = {
      a: v.string(),
      b: v.optional(v.number()),
    };
    type FromShape = Infer<typeof shape>;
    assertType<AssertEqual<FromShape, { a: string; b?: number | undefined }>>(true);

    type ExternalSchema = StandardSchemaV1<{ raw: string }, { parsed: number }>;
    type FromExternal = Infer<ExternalSchema>;
    assertType<AssertEqual<FromExternal, { parsed: number }>>(true);
  });

  test("validateArgs & validateReturn work with shapes, validators, sync and async Standard Schema", async () => {
    // 1. ValidatorShape
    const shapeArgs = await validateArgs(
      { title: v.string(), limit: v.optional(v.int()) },
      { title: "Hello" },
    );
    expect(shapeArgs).toEqual({ title: "Hello" });

    // 2. Sync external Standard Schema (e.g. Zod-like)
    const syncZodLike: StandardSchemaV1<{ count: string }, { count: number }> = {
      "~standard": {
        version: 1,
        vendor: "zod",
        validate(raw) {
          const obj = raw as { count?: unknown };
          const n = Number(obj?.count);
          if (!Number.isFinite(n)) {
            return { issues: [{ message: "Invalid count", path: [{ key: "count" }] }] };
          }
          return { value: { count: n } };
        },
      },
    };
    const synced = validateArgsSync(syncZodLike, { count: "42" });
    expect(synced).toEqual({ count: 42 });
    expect(() => validateArgsSync(syncZodLike, { count: "nope" })).toThrow(AndromedusError);

    // 3. Async external Standard Schema
    const asyncSchema: StandardSchemaV1<{ email: string }, { email: string }> = {
      "~standard": {
        version: 1,
        vendor: "custom-async",
        async validate(raw) {
          await Promise.resolve();
          const obj = raw as { email?: unknown };
          if (typeof obj?.email !== "string" || !obj.email.includes("@")) {
            return { issues: [{ message: "Invalid email", path: ["email"] }] };
          }
          return { value: { email: obj.email.toLowerCase() } };
        },
      },
    };
    const asyncRes = await validateArgs(asyncSchema, { email: "DEV@EXAMPLE.COM" });
    expect(asyncRes).toEqual({ email: "dev@example.com" });
    expect(() => validateArgsSync(asyncSchema, { email: "dev@example.com" })).toThrow(
      AndromedusError,
    );
    await expect(validateArgs(asyncSchema, { email: "bad" })).rejects.toThrow(AndromedusError);

    // 4. Undefined args validator
    expect(await validateArgs(undefined, undefined)).toEqual({});
    expect(await validateArgs(undefined, { any: 1 })).toEqual({ any: 1 });
    await expect(validateArgs(undefined, "not-an-object")).rejects.toThrow(AndromedusError);

    // 5. validateReturn
    expect(await validateReturn(v.int(), 7)).toBe(7);
    await expect(validateReturn(v.int(), "seven")).rejects.toThrow(AndromedusError);
    expect(await validateReturn(undefined, "passthrough")).toBe("passthrough");
  });
});
