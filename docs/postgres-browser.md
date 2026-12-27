# Browse external Postgres in the console

Realtime works without any browsing access. To see an existing database in **Data**, run an optional read-only endpoint in your application. Your database stays private. The console receives the metadata and records you expose, so use a separate connector secret and allowlist for each project and environment.

## Choose a visibility policy

Use an array of table policies to expose a fixed set of fields. For a database-wide browser, set `tables: "all"` in the server-side configuration instead. The reader role defines the catalog in this mode. It includes all readable application tables, partitioned tables, views and materialized views outside system schemas. A visible column requires both schema usage and column SELECT. Future tables and columns become visible as the role gains access. The browser checks the catalog on every request and leaves row-level policies in effect. Review view ownership, public privileges and inherited grants before turning on discovery.

Both modes start with schema visibility. Enable rows independently on the application and console. In discovery mode an untargeted schema request returns `{"catalog":true,"tables":[]}`. The console then reads the catalog in pages of 1,000 relations. It requests metadata for a selected relation before reading rows.

```js
const browse = createPostgresBrowser({ pool, tables: "all", audit });
await browse({ action: "catalog", page: 0 });
await browse({ action: "schema", schema: "catalog", table: "products" });
await browse({
  action: "rows", schema: "catalog", table: "products",
  columns: ["id", "title"], page: 0, sort: "id", direction: "asc",
}, { rows: true });
```

Discovery supports quoted identifiers, composite primary keys and tables without primary keys. Each read can select up to 24 columns across 20 records. Choose a projection on wider tables. Searches span all readable columns unless a filter column is specified. Page numbers are zero-based. The 2.5-second statement timeout still applies to deep offsets. Tables without keys can move between pages after concurrent edits or storage rewrites. Sorting falls back to text for types without native B-tree ordering.

## Fixed table policies

1. Create a dedicated Postgres login with no ownership, role inheritance, superuser privileges or RLS bypass. Grant schema usage and SELECT only on approved columns. Prefer a curated view if records need row filtering. Review view ownership and applicable row-level policies with the permissions of the actual connector login.
2. Configure an allowlist of schema, table and column names. Leave out secrets and sensitive fields. Masked columns expose their names and types. Their contents cannot be selected, sorted or searched. Never grant the reader access to masked data. Inspect JSON fields for embedded confidential information before exposing them.
3. Enable row access in the application only when needed. A table with `mode: "schema"` always shows metadata only. Tables with `mode: "rows"` also require a per-call row grant from the application and the row permission in the console. Choose a unique, non-null, orderable key for stable sorting.
4. Generate a random connector secret of at least 32 printable characters. Store it server-side. Scope it to the console operations you're willing to expose.

For example, grant the reader permission to see just two product columns:

```sql
GRANT USAGE ON SCHEMA catalog TO catalog_reader;
GRANT SELECT (id, title) ON catalog.products TO catalog_reader;
```

## Mount the connector

Use the following example in a Node 18+ or Bun backend with the SDK and `pg` installed. The handler expects a Web Request. Mount it at `POST /connector/data`, require HTTPS, rate-limit access and cap request bodies at 16 KiB before handing them to the handler.

```js
import { timingSafeEqual } from "node:crypto";
import pg from "pg";
import { createPostgresBrowser, BrowserRequestDenied } from "andromedus/postgres";

const { READER_URL, CONNECTOR_SECRET, CONNECTOR_DATA } = process.env;
if (!READER_URL || !CONNECTOR_SECRET || CONNECTOR_SECRET.length < 32) {
  throw Error("Missing reader configuration");
}
const expected = Buffer.from("Bearer " + CONNECTOR_SECRET);
const pool = new pg.Pool({ connectionString: READER_URL, max: 2, connectionTimeoutMillis: 2000 });
pool.on("error", () => console.warn("Reader connection unavailable"));
const browse = createPostgresBrowser({
  pool,
  tables: [
    { schema: "catalog", table: "products", mode: "rows", key: "id",
      columns: ["id", "title", "cost"], masked: ["cost"], realtime: true },
    { schema: "catalog", table: "categories", mode: "schema", columns: ["id"] },
  ],
  audit: event => console.info("console.data", event),
});

export async function handleData(request) {
  const supplied = Buffer.from(request.headers.get("authorization") ?? "");
  const headers = { "cache-control": "private, no-store", "content-type": "application/json" };
  if (request.method !== "POST" || !["schema", "rows"].includes(CONNECTOR_DATA) ||
      supplied.length !== expected.length || !timingSafeEqual(supplied, expected)) {
    return new Response(null, { status: 404, headers });
  }
  try {
    const data = await browse(await request.json(), { rows: CONNECTOR_DATA === "rows" });
    return new Response(JSON.stringify(data), { headers });
  } catch (error) {
    return new Response(null, { status: error instanceof BrowserRequestDenied ? 403 : 503, headers });
  }
}
```

The audit callback runs before accessing Postgres and can reject the operation. Record reads include the schema, table and page. Keep request bodies, search strings, credentials and results out of logs.

## Connect and verify

Choose **Postgres → Connect your own Postgres** in the console. Configure the project connector with its HTTPS base URL (e.g. `https://example.com/connector`), shared secret and schema access. The console appends `/data`. Set `CONNECTOR_DATA=schema` in the application.

Open **Data** and verify the column types, primary keys, indexed columns and relationships to other allowed columns. The realtime indicator reflects the table configuration. It does not inspect or install triggers. To enable **Records**, change both grants to `rows`. Check the same page with access restricted again before using real records.

Queries run in a read-only transaction with a 2.5 second statement timeout. Fixed policies allow up to 64 tables, 16 columns per table and simple SQL identifiers of up to 63 ASCII characters. The browser searches literal text (128 characters maximum) and sorts by native column value, so choose sortable column types. Fixed policies return 20 records per page with a maximum offset of 10,000. Cell previews display up to 1,024 characters. Changes between pages can shift records. There is no free-form SQL or write operation.

Disable data access on either side to remove console browsing while retaining realtime. Disable the endpoint or rotate the shared secret to revoke direct service access.
