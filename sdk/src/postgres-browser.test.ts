import { expect, test } from "bun:test";
import { createPostgresBrowser, BrowserRequestDenied, type BrowserAccess, type BrowserTable } from "./postgres-browser";

const table: BrowserTable = {
  schema: "app", table: "products", mode: "rows", key: "id",
  columns: ["id", "name", "cost"], masked: ["cost"],
};
const input = { action: "rows", schema: "app", table: "products" } as const;
function fixture(fail = false) {
  const calls: [string, unknown[]?][] = [];
  const audit: BrowserAccess[] = [];
  let released = false;
  const client = {
    async query(sql: string, params?: unknown[]) {
      calls.push([sql, params]);
      if (fail && sql.startsWith("SELECT")) throw new Error("query failed");
      return { rows: sql.includes("pg_class")
        ? table.columns.map(name => ({ schema: "app", table: "products", name }))
        : Array.from({ length: 21 }, (_, id) => ({ id: String(id), name: "SKU" })) };
    },
    release() { released = true; },
  };
  const options = { pool: { connect: async () => client }, tables: [table], audit: (event: BrowserAccess) => { audit.push(event); } };
  return { browse: createPostgresBrowser(options), options, audit, calls, released: () => released };
}

test("default visibility is schema only, even when a table permits browsing", async () => {
  const f = fixture();
  await expect(f.browse(input)).rejects.toThrow(BrowserRequestDenied);
  expect(f.calls).toHaveLength(0);
  const { tables } = await f.browse({ action: "schema" });
  expect(tables?.[0]?.mode).toBe("schema");
  expect(tables?.[0]?.columns[2]?.masked).toBe(true);
  expect(f.audit).toEqual([{ action: "schema" }]);
  const metadataOnly = createPostgresBrowser({ ...f.options, tables: [{ ...table, mode: "schema" }] });
  await expect(metadataOnly(input, { rows: true })).rejects.toThrow(BrowserRequestDenied);
});

test("checks identifiers and grants before querying, including masked sorting and filtering", async () => {
  const f = fixture();
  for (const patch of [
    { action: "query" }, { table: "other" }, { schema: "pg_catalog" }, { sort: "cost" },
    { direction: "next" }, { filter: "cost" }, { page: -1 }, { page: 501 }, { search: "x".repeat(129) },
  ]) {
    await expect(f.browse({ ...input, ...patch }, { rows: true })).rejects.toThrow(BrowserRequestDenied);
  }
  expect(f.calls).toHaveLength(0);
  for (const name of ["pg_catalog", "bad-name", "information_schema", "x".repeat(64)]) {
    expect(() => createPostgresBrowser({ ...f.options, tables: [{ ...table, schema: name }] })).toThrow();
  }
});

test("uses fixed projection, bound values and a read-only transaction with limited pages", async () => {
  const f = fixture();
  const result = await f.browse({ ...input, search: "sample", filter: "name", page: 1 }, { rows: true });
  expect(result.rows).toHaveLength(20);
  expect(result.more).toBe(true);
  expect(f.calls[0]?.[0]).toBe("BEGIN READ ONLY");
  expect(f.calls[2]?.[0]).toContain("statement_timeout");
  const [query, params] = f.calls[3]!;
  expect(query).toContain("LIMIT 21 OFFSET 20");
  expect(query).not.toContain("cost");
  expect(query).not.toContain("sample");
  expect(params).toEqual(["sample"]);
  expect(f.audit).toEqual([{ ...input, page: 1 }]);
  expect(f.calls.at(-1)?.[0]).toBe("ROLLBACK");
  expect(f.released()).toBe(true);
});

test("failures roll back the transaction and release the connection", async () => {
  const f = fixture(true);
  await expect(f.browse(input, { rows: true })).rejects.toThrow("query failed");
  expect(f.calls.at(-1)?.[0]).toBe("ROLLBACK");
  expect(f.released()).toBe(true);
});

test("catalog discovery requires explicit opt-in, pages metadata and defaults to schema-only", async () => {
  const f = fixture();
  const discover = createPostgresBrowser({ ...f.options, tables: "all" });
  expect(await discover({ action: "schema" })).toEqual({ tables: [], catalog: true });
  await expect(f.browse({ action: "catalog" })).rejects.toThrow(BrowserRequestDenied);
  await expect(discover(input)).rejects.toThrow(BrowserRequestDenied);
  for (const schema of ["pg_catalog", "pg_temp_1", "information_schema"]) {
    await expect(discover({ ...input, schema }, { rows: true })).rejects.toThrow(BrowserRequestDenied);
  }
  for (const page of [-1, 0.1, Number.MAX_SAFE_INTEGER]) {
    await expect(discover({ action: "catalog", page })).rejects.toThrow(BrowserRequestDenied);
  }
  expect(f.calls).toHaveLength(0);
  await discover({ action: "catalog", page: 1 });
  expect(f.calls[3]?.[0]).toContain("has_column_privilege");
  expect(f.calls[3]?.[1]).toEqual([1000]);
  expect(f.audit).toEqual([{ action: "catalog", page: 1 }]);
});

test("catalog reads recheck the visible columns and enforce the projection bound on every page", async () => {
  const f = fixture();
  const discover = createPostgresBrowser({ ...f.options, tables: "all" });
  for (const patch of [
    { columns: ["other"] }, { columns: [] }, { columns: ["id", "id"] }, { sort: "other" },
    { filter: "other" }, { columns: Array(25).fill("id") }, { page: Number.MAX_SAFE_INTEGER },
  ]) {
    await expect(discover({ ...input, ...patch }, { rows: true })).rejects.toThrow(BrowserRequestDenied);
  }
  await discover({ ...input, columns: ["name"], page: 600, search: "gadget" }, { rows: true });
  const [sql, params] = f.calls.at(-2)!;
  expect(sql).toContain('SELECT left(src."name"::text, 1025) AS col0 FROM "app"."products"');
  expect(sql).toContain("LIMIT 21 OFFSET 12000");
  expect(params).toEqual(["gadget"]);
  expect(f.calls.at(-1)?.[0]).toBe("ROLLBACK");
});
