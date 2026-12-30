// Run after building ../sdk. Miniflare starts workerd locally, no provider access required.
import assert from "node:assert/strict";
import { createHash, createHmac, randomUUID } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { createAndromedusClient } from "../../sdk/dist/client.js";
import { createLiveServer } from "../../sdk/dist/server.js";
import { anyApi } from "../../sdk/dist/functions.js";
import { runCli } from "../../sdk/dist/cli.js";
import { scaffoldBackendProject } from "../../sdk/dist/codegen.js";

const root = fileURLToPath(new URL("../", import.meta.url));
const cwd = mkdtempSync(join(root, ".smoke-functions-"));
const api = "https://api.andromedus.dev";
const slug = "hosted";
const key = randomUUID();
const pk = randomUUID();
const hash = (token) => createHash("sha256").update(token).digest("hex");
const config = {
  id: "project1",
  limits: { maxShards: 4 },
  webhookUrl: "https://trial.example/queue",
  slug,
  allowedOrigins: ["https://frontend.example"],
  authConfig: { mode: "mixed", allowAnonymous: true },
  signingSecret: randomUUID(),
  apiKeys: [
    { id: "owner", role: "server", keyHash: hash(key) },
    { id: "guest", role: "publishable", keyHash: hash(pk) },
  ],
};
const source = await build({
  entryPoints: [join(root, "src/index.ts")],
  write: false,
  bundle: true,
  format: "esm",
  external: ["cloudflare:workers"],
});
// A local operator grants exactly one handler permission on its current release.
let previewLookups = 0;
let controlOffline = false;
const preview = {
  ...config, id: "project3", slug: "dev-preview", webhookUrl: null, isAnonymous: true,
  updatedAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 600_000).toISOString(),
};
let routeReads = 0;
const registered = {
  ...config, id: "project4", slug: "registered", webhookUrl: null, ownerId: "owner4",
  registeredRoute: true, usageMode: "enforce", updatedAt: new Date().toISOString(),
};
const effects = [];
const handoffs=[];
const mf = new Miniflare(
  convertV4MiniflareOptions({
    modules: true,
    script: source.outputFiles[0].text.replace("provider: provider(env)", `provider: (sql,req,now,report) => provider({...env,LIVE_GRANTS:JSON.stringify([{
      project:"project1",path:"workers:process",payer:"test",models:["test"],email:true,
      dailyCents:2,subjectCents:2,maxCents:1,release:req.release
    }])})(sql,req,now,report)`),
    outboundService: async request => {
      if (request.url.startsWith("https://control.example/api/live/internal/projects/registered")) {
        routeReads++;
        if (controlOffline) return new Response(null, { status: 503 });
        return Response.json({ ...registered, ...(request.url.endsWith("?route=1") && {routeUntil: Date.now()+600_000}) });
      }
      if (request.url === "https://control.example/api/live/internal/projects/dev-preview") {
        previewLookups++;
        if (controlOffline) return new Response(null, { status: 503 });
        return Response.json(preview);
      }
      if (request.url!=="https://trial.example/queue") return new Response(null,{status:403});
      handoffs.push(await request.json());
      return new Response(null,{status:204});
    },
    serviceBindings: { LIVE_PROVIDER: async request => {
      const {operation,input} = await request.json();
      effects.push(operation === "ai" ? input.prompt : input.text);
      return Response.json({chargedCents:1,value:operation === "ai" ? "summary of " + input.prompt : "sent"});
    } },
    compatibilityDate: "2026-08-01",
    bindings: {
      DURANGO_CONTROL_PLANE_URL: "https://control.example",
      DURANGO_LIVE_CONTROL_SECRET: "test-control",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config, { ...config, id: "project2", slug: "sibling" }]),
    },
    workerLoaders: { FUNCTION_LOADER: {} },
    r2Buckets: ["STORAGE_BUCKET"],
    durableObjects: { LIVE_USAGE: { className: "LiveUsage", useSQLite: true }, LIVE_HUB: { className: "DurangoLiveHub", useSQLite: true } },
  }),
);
try {
  const { functionsDir } = scaffoldBackendProject(cwd);
  const schemaFile = join(functionsDir, "schema.ts");
  const replay = join(root, "../sdk/examples/lap-replay");
  writeFileSync(join(cwd, "physics.mjs"), readFileSync(join(replay, "physics.mjs")));
  writeFileSync(join(cwd, "lap-schema.mjs"), readFileSync(join(replay, "andromedus/schema.mjs")));
  writeFileSync(join(functionsDir, "ranked.mjs"), readFileSync(join(replay, "andromedus/ranked.mjs")));
  writeFileSync(
    schemaFile,
    'import lapSchema from "../lap-schema.mjs";\n' + readFileSync(schemaFile, "utf8").replace(
      "  tasks: defineTable(",
      `
  ...lapSchema.tables,
  docs: defineTable({
    title:v.string(), embedding:v.array(v.number())
  }).searchIndex("by_title",{searchField:"title"}).vectorIndex("by_embedding",{vectorField:"embedding",dimensions:3}),
  tasks: defineTable(`,
    ),
  );
  writeFileSync(
    join(functionsDir, "other.ts"),
    `
    import { action, internalQuery, mutation, query } from "./_generated/server";
    import { internal } from "./_generated/api";
    export const noEgress = action(async () => {
      try { await fetch("https://unreachable.invalid/"); return false; }
      catch { return true; }
    });
    export const byId = query(async (ctx, args)=>ctx.db.get("tasks", args.id));
    export const owned = query(async ctx=>ctx.db.query("tasks").where({createdBy:ctx.auth.getUser()?.id}).collect());
    export const identity = query(async ctx=>ctx.auth.requireUser().id);
    export const large = query(async ctx=>ctx.auth.requireUser().id.repeat(5000));
    export const doc = mutation(async ctx=>ctx.db.insert("docs",{title:"searchable",embedding:[1,0,0]}));
    export const search = query(async ctx=>ctx.db.query("docs").withSearchIndex("by_title",q=>q.search("title","searchable")).collect());
    export const vector = query(async ctx=>ctx.db.vectorSearch("docs","by_embedding",{vector:[1,0,0],limit:5}));
    export const filtered = query(async ctx=>ctx.db.query("tasks").filter(q=>q.eq("done",false)).collect());
    export const secret = internalQuery(async ctx => ctx.env.PRIVATE);
    export const roundTrip = action(async ctx => {
      const meta = await ctx.storage.store("hello");
      const { storageId } = meta;
      const info = await ctx.storage.getMetadata(storageId);
      const file = await ctx.storage.get(storageId);
      const link = await ctx.storage.getUrl(storageId);
      const listed = await ctx.storage.list({prefix:storageId});
      const deleted = await ctx.storage.delete(storageId);
      return { text: new TextDecoder().decode(file.bytes), size:info.sizeBytes,
        link:link.startsWith("https://api.andromedus.dev/v1/projects/hosted/"), listed:listed.length, deleted };
    });
    export const upload = mutation(async ctx => (await ctx.storage.generateUploadUrl()).uploadUrl);
    export const ping = action(async ctx => Boolean(await ctx.runQuery(internal.other.secret, {})));
    export const count = query(async ctx => ctx.db.query("tasks").count());
    export const page = query(async (ctx, args) => ctx.db.query("tasks").paginate({ limit: 1, cursor: args.cursor }));
    export const rollback = mutation(async ctx => {
      await ctx.db.insert("tasks", { title: "gone", roomId: "r", done: false });
      throw new Error(ctx.env.PRIVATE);
    });
    export const insertAndCheck = mutation(async ctx => {
      const id = await ctx.db.insert("tasks", {title:"created", roomId:"r", done:false});
      return (await ctx.db.get("tasks", id)).title;
    });
    export const collide = mutation(async ctx => {
      const item = { _id:"dupe", title:"collision", roomId:"r", done:false };
      await ctx.db.insert("tasks", item);
      await ctx.db.insert("tasks", item);
    });
  `,
  );
  writeFileSync(
    join(functionsDir, "http.ts"),
    `
    import { httpRouter } from "andromedus/functions";
    const router = httpRouter();
    router.route({path:"/stripe", method:"POST", handler:async (ctx, req) => {
      const raw = await req.text();
      const key = await crypto.subtle.importKey("raw",new TextEncoder().encode(ctx.env.PRIVATE),
        {name:"HMAC",hash:"SHA-256"},false,["verify"]);
      const sig = Uint8Array.from(atob(req.headers.get("stripe-signature")), c => c.charCodeAt(0));
      if (!await crypto.subtle.verify("HMAC",key,sig,new TextEncoder().encode(raw))) return new Response("denied",{status:403});
      const {id} = JSON.parse(raw);
      await ctx.queues.send("documents", {id});
      return Response.json({accepted:true},{status:202});
    }});
    export default router;
  `,
  );
  writeFileSync(
    join(functionsDir, "crons.ts"),
    `
    import { cronJobs } from "andromedus/functions";
    const crons = cronJobs();
    crons.daily("cleanup",{hourUTC:3,minuteUTC:0},"workers:cleanup");
    export default crons;
  `,
  );
  writeFileSync(
    join(functionsDir, "workers.ts"),
    `
    import { defineQueue, defineWorkflow, internalMutation, action } from "./_generated/server";
    import { api } from "./_generated/api";
    export const upload = action(async ctx => (await ctx.storage.store("document")).storageId);
    export const cleanup = internalMutation(async ctx => {
      for (const item of await ctx.db.query("tasks").where({done:true}).take(20)) await ctx.db.delete("tasks",item._id);
    });
    export const documents = defineQueue({name:"documents", handler:async(ctx,msg) => {
      await ctx.workflows.create("process",{id:"document-workflow",params:msg.body});
    }});
    export const process = defineWorkflow({name:"process", handler:async(ctx,{id}) => {
      try {
        await ctx.step.waitForEvent("expire",{type:"absent",timeoutMs:10});
        throw new Error("Expected timeout");
      } catch (error) {
        if (error.message !== "Workflow event timed out.") throw error;
      }
      const approved = await ctx.step.waitForEvent("approved",{type:"review",timeoutMs:15000});
      if (!approved) throw new Error("Missing approval");
      try {
        await ctx.step.do("retry",async () => {
          await ctx.runMutation(api.other.doc,{});
          await ctx.queues.send("documents",{id:"must-not-commit"});
          throw new Error("retry once");
        },{retries:{limit:1,delayMs:10}});
        throw new Error("Missing failure");
      } catch (error) {
        if (error.message !== "Workflow step failed.") throw error;
      }
      try {
        await ctx.step.do("charge", async () => {
          await ctx.runMutation(api.other.doc, {});
          await ctx.queues.send("documents", {id:"must-not-commit"});
          throw new Error("declined");
        });
        throw new Error("Expected failure");
      } catch (error) {
        if (error.message !== "Workflow step failed.") throw error;
        await ctx.step.do("compensate", () => ctx.runMutation(api.other.doc, {}));
      }
      const summary = await ctx.step.do("summary",async () => {
        const file = await ctx.storage.get(id);
        return ctx.ai.generate({model:"test",prompt:new TextDecoder().decode(file.bytes),idempotencyKey:id});
      });
      await ctx.step.sleep("pause",10);
      await ctx.step.sendToShard("index",{shardKey:"tenant-A",queue:"search",body:{id}});
      return ctx.step.do("notify", () => ctx.email.send({to:"trial@example.invalid",subject:"Ready",text:summary,idempotencyKey:id}));
    }});
  `,
  );
  // A portable module exporting i32.add. Both local staging and the hosted
  // loader must bind the same compiled module, including after rollback.
  writeFileSync(join(cwd, "add.wasm"), Buffer.from("AGFzbQEAAAABBwFgAn9/AX8DAgEABwcBA2FkZAAACgkBBwAgACABags=", "base64"));
  writeFileSync(join(functionsDir, "math.ts"), `
    import { compute, internalCompute } from "./_generated/server";
    import { v } from "andromedus/values";
    import add from "../add.wasm";
    export const privateSum = internalCompute({ cpu: "10ms", handler: () => 9 });
    export const sum = compute({
      cpu: "2s", args: { n: v.number() },
      handler: async (ctx, {n}) => {
        if (ctx.env || ctx.db || ctx.storage) throw Error("Unexpected capability");
        await ctx.progress(50);
        return { user: ctx.userId, total: new WebAssembly.Instance(add).exports.add(n, 2) };
      }
    });
  `);
  const secret = randomUUID();
  let deployment;
  const io = {
    cwd,
    stdout: () => {},
    env: { ANDROMEDUS_URL: api, ANDROMEDUS_PROJECT: slug, ANDROMEDUS_SECRET_KEY: key },
    fetch: (url, init) => {
      if (String(url).endsWith("/fn/deploy")) deployment = JSON.parse(init.body);
      return mf.dispatchFetch(String(url), {
        ...init,
        headers: Object.fromEntries(new Headers(init.headers)),
        signal: undefined,
      });
    },
  };
  assert.equal(await runCli(["env", "set", "PRIVATE", secret], io), 0);
  assert.equal(await runCli(["deploy", "--json"], io), 0);
  const pub = { "X-Andromedus-Publishable-Key": pk };
  const auth = { Authorization: "Bearer " + key };
  async function request(route, body, headers = pub, expected = 200, project = slug) {
    const res = await mf.dispatchFetch(api + "/v1/projects/" + project + "/fn/" + route, {
      method: body ? "POST" : "GET",
      headers: { ...headers, "Content-Type": "application/json" },
      body: body ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    assert.equal(res.status, expected, route + ": " + text);
    assert(!text.includes(secret), "environment leaked");
    return JSON.parse(text);
  }
  const cors = await mf.dispatchFetch(api + "/v1/projects/" + slug + "/fn/query", {
    method: "OPTIONS",
    headers: {
      origin: "https://frontend.example",
      "Access-Control-Request-Method": "POST",
      "Access-Control-Request-Headers": "authorization, content-type, x-andromedus-publishable-key",
    },
  });
  assert(cors.ok);
  assert.match(cors.headers.get("access-control-allow-headers"), /x-andromedus-publishable-key/i);
  await request("deploy", {}, pub, 401);
  assert(deployment.schema);
  deployment.expectedDeployment = deployment.version;
  await request("deploy", { ...deployment, version: randomUUID() }, auth, 400);
  await request("deploy", { ...deployment, expectedDeployment: null }, auth, 409);
  await request("deploy", { ...deployment, expectedDeployment: randomUUID() }, auth, 409);
  await request("deploy", { ...deployment, expectedDeployment: null, env: {} }, auth, 200, "sibling");
  assert.equal((await request("action", { path: "other:ping" }, pub, 200, "sibling")).value, false);
  assert.equal((await request("action", { path: "other:ping" })).value, true);
  deployment.expectedDeployment = undefined;
  await request("deploy", { ...deployment, bundle: "invalid code" }, auth, 400);
  await request("deploy", { ...deployment, schema: { ...deployment.schema, expectedVersion: 0 } }, auth, 409);
  // Verify the schema migration rolls back even when the manifest fails AFTER the DDL succeeds.
  const extra = { name: "otherTable", indexes: [], columns: [] };
  const snapshot = { ...deployment.schema.snapshot, tables: [...deployment.schema.snapshot.tables, extra] };
  await request(
    "deploy",
    {
      ...deployment,
      manifest: { ...deployment.manifest, blob: "x".repeat(100_000) },
      schema: { snapshot, expectedVersion: 1 },
    },
    auth,
    413,
  );
  const schema = await (await mf.dispatchFetch(api + "/v1/projects/" + slug + "/schema", { headers: auth })).json();
  assert.equal(schema.version, 1);
  assert.deepEqual(schema.tables.map((table) => table.name).sort(), ["docs", "laps", "tasks"]);
  assert.deepEqual((await request("action", { path: "other:roundTrip" })).value, {
    text: "hello",
    size: 5,
    link: true,
    listed: 1,
    deleted: true,
  });
  assert((await request("mutation", { path: "other:upload" })).value.includes("/storage/upload?token="));
  await request("query", { path: "other:count" }, {}, 401);
  await request("query", { path: "other:count" }, { ...pub, Authorization: "Bearer malformed" }, 401);
  const encoded = (data) => Buffer.from(JSON.stringify(data)).toString("base64url");
  const header = encoded({ alg: "HS256" });
  const payload = encoded({ sub: "verified", exp: Math.floor(Date.now() / 1000) + 300 });
  const signature = createHmac("sha256", config.signingSecret)
    .update(header + "." + payload)
    .digest("base64url");
  const signed = { ...pub, Authorization: "Bearer " + header + "." + payload + "." + signature };
  assert.equal((await request("query", { path: "other:identity", user: { id: "spoofed" } }, signed)).value, "verified");
  await request("query", { path: "other:identity", user: { id: "spoofed" } }, pub, 401);
  const options = { url: api, project: slug, fetch: io.fetch };
  const server = createLiveServer({ ...options, secretKey: key });
  assert.equal(await server.fn.query("other:secret"), secret);
  const client = createAndromedusClient({
    ...options,
    publishableKey: pk,
    getToken: async () => signed.Authorization.slice(7),
  });
  assert.equal(await client.query(anyApi.other.identity), "verified");
  const calculation = { op: "run", path: "math:sum", args: { n: 40 } };
  await request("compute", { ...calculation, user: {id: "spoofed"}, server: true }, pub, 401);
  await request("action", calculation, signed, 404);
  await request("compute", {op:"configure", dailyCpuMs:0}, signed, 403);
  assert.deepEqual(await client.compute(anyApi.math.sum, { n: 40 }), { user: "verified", total: 42 });
  assert.deepEqual(await server.fn.compute("math:sum", { n: 41 }), { user: null, total: 43 });
  const job = await client.jobs.start(anyApi.math.sum, { n: 42 }, { idempotencyKey: "sum-42" });
  assert.equal((await client.jobs.start(anyApi.math.sum, { n: 42 }, { idempotencyKey: "sum-42" })).id, job.id);
  for (let i = 0; i < 100; i++) {
    const current = await client.jobs.get(job.id);
    if (current.status === "completed" || current.status === "failed") break;
    await new Promise(resolve => setTimeout(resolve, 50));
  }
  assert.deepEqual((await client.jobs.get(job.id)).result, { user: "verified", total: 44 });
  const privateCall = { op: "run", path: "math:privateSum", args: {} };
  await request("compute", privateCall, signed, 404);
  assert.equal(await server.fn.compute("math:privateSum"), 9);
  // An authenticated action verifies the lap privately and commits only
  // a better time. The client can neither call the verifier nor set a time.
  const inputs = "110002110010".repeat(403).slice(0, 4829);
  const lap = await client.mutation(anyApi.ranked.begin, {});
  await request("compute", { op: "run", path: "ranked:verify", args: { inputs }, allowInternal: true }, signed, 404);
  await request("mutation", { path: "ranked:record", args: { run: lap.run, player: "verified", version: lap.course, ticks: 1 } }, signed, 404);
  const submit = (run, log) => client.action(anyApi.ranked.submit, { run, inputs: log });
  assert.equal(await submit(lap.run, inputs.slice(0, -1)), false);
  assert.equal(await client.query(anyApi.ranked.best, {}), null);
  assert.equal(await submit(lap.run, inputs), true);
  assert.equal(await submit(lap.run, inputs), false);
  const nextRun = await client.mutation(anyApi.ranked.begin, {});
  assert.equal(await submit(nextRun.run, inputs + "0"), false);
  assert.equal(await client.query(anyApi.ranked.best, {}), 4829);
  // Removing the initial acceleration produces a valid, one-tick faster replay.
  assert.equal(await submit(nextRun.run, inputs.slice(1)), true);
  assert.equal(await client.query(anyApi.ranked.best, {}), 4828);
  const lastRun = await client.mutation(anyApi.ranked.begin, {});
  // The same global hub must authorize a signed query and a Compute call
  // without another control-plane trip. Credentials remain per request.
  rmSync(join(functionsDir, "crons.ts"));
  assert.equal(await runCli(["deploy", "--json"], {
    ...io, env: { ...io.env, ANDROMEDUS_PROJECT: preview.slug },
    fetch: (url, init) => mf.dispatchFetch(String(url), {
      ...init, headers: Object.fromEntries(new Headers(init.headers)), signal: undefined,
    }),
  }), 0);
  const identity = { path: "other:identity" };
  assert.equal((await request("query", identity, signed, 200, "dev-preview")).value, "verified");
  // Check both inline and streamed replies on the authenticated path.
  for (const [path, repeats] of [["other:identity", 1], ["other:large", 5000]]) {
    const response = await mf.dispatchFetch(api + "/v1/projects/dev-preview/fn/query", {
      method: "POST", headers: { ...signed, origin: "https://frontend.example", "content-type": "application/json" },
      body: JSON.stringify({ path }),
    });
    assert.equal(response.headers.get("access-control-allow-origin"), "https://frontend.example");
    assert.equal(response.headers.get("cache-control"), "no-store");
    assert.equal(response.headers.get("server-timing"), null);
    const data = await response.json();
    assert.equal(response.status, 200, data.message);
    assert.equal(data.value, "verified".repeat(repeats));
  }
  // The outer call fits the router limit. The hub envelope including
  // authenticated caller metadata still has to fit the same byte budget.
  const padded = { ...calculation, padding: "" };
  padded.padding = "é".repeat(Math.floor((256 * 1024 - JSON.stringify(padded).length) / 2));
  await request("compute", padded, signed, 413, "dev-preview");
  const warm = previewLookups;
  assert(warm > 0);
  assert.equal((await request("query", { path: "other:count" }, auth, 200, "dev-preview")).value, 0);
  assert.deepEqual((await request("compute", calculation, signed, 200, "dev-preview")).value, { user: "verified", total: 42 });
  assert.equal((await request("compute", privateCall, auth, 200, "dev-preview")).value, 9);
  await request("compute", privateCall, signed, 404, "dev-preview");
  await request("query", identity, { ...pub, Authorization: "Bearer bad" }, 401, "dev-preview");
  assert.equal(previewLookups, warm);
  const previewUsage = await request("compute", { op: "usage" }, auth, 200, "dev-preview");
  assert.equal(previewUsage.value.reservedCpuMs, 2010);
  assert.equal(previewUsage.value.attempts, 2);
  assert.equal(previewLookups, warm + 1);
  await request("action", { path: "other:ping" }, auth, 200, "dev-preview");
  assert.equal(previewLookups, warm + 2);
  const hints = await (await mf.getCaches()).open("preview-hubs-v1");
  const hint = await hints.match("https://control.example/.well-known/preview-hub/dev-preview");
  assert.equal(await hint?.text(), preview.id);
  // Clear the router's memory without touching the verified global hub.
  const invalidated = await mf.dispatchFetch(api + "/v1/internal/cache/invalidate", {
    method: "POST", headers: { "x-control-plane-secret": "test-control" },
    body: JSON.stringify({ slug: preview.slug }),
  });
  assert.equal(invalidated.status, 200);
  const timed = async (kind, body, credentials) => mf.dispatchFetch(
    api + "/v1/projects/dev-preview/fn/" + kind + "?timing=1", {
      method: "POST", headers: { ...credentials, "content-type": "application/json" },
      body: JSON.stringify(body),
    });
  const resumed = await timed("query", identity, signed);
  assert.equal((await resumed.json()).value, "verified");
  const previewTiming = resumed.headers.get("server-timing");
  assert.match(previewTiming, /config;dur=\d+;desc="regional"/);
  assert.match(previewTiming, /access;dur=\d+;desc="confirmed"/);
  assert.match(previewTiming, /exec;dur=\d+/);
  assert.equal(previewLookups, warm + 2);
  const streamed = await timed("query", { path: "other:large" }, signed);
  assert.equal((await streamed.json()).value.length, 40000);
  assert.match(streamed.headers.get("server-timing"), /exec;dur=\d+/);
  const denied = await timed("query", identity, { ...pub, Authorization: "Bearer bad" });
  assert.equal(denied.status, 401);
  assert.equal(denied.headers.get("server-timing"), null);
  const resumedCompute = await timed("compute", privateCall, auth);
  assert.equal((await resumedCompute.json()).value, 9);
  assert.match(resumedCompute.headers.get("server-timing"), /config;dur=\d+;desc="memory"/);
  assert.equal(previewLookups, warm + 2);
  // Upgrade an existing preview, then lose both router memory and control.
  const invalidate = () => mf.dispatchFetch(api + "/v1/internal/cache/invalidate", {
    method: "POST", headers: { "x-control-plane-secret": "test-control" },
    body: JSON.stringify({ slug: preview.slug }),
  });
  preview.localPreview = true;
  preview.updatedAt = new Date().toISOString();
  await invalidate();
  await hints.delete("https://control.example/.well-known/preview-hub/dev-preview");
  await request("query", identity, signed, 200, "dev-preview");
  const bucket = await mf.getR2Bucket("STORAGE_BUCKET");
  const waitForId = async project => {
    for (let i=0; i<100; i++) {
      if (await (await bucket.get("routing/v1/" + project.slug))?.text() === project.id) return;
      await new Promise(resolve => setTimeout(resolve, 10));
    }
    assert.fail("No durable route for " + project.slug);
  };
  await waitForId(preview);
  await hints.delete("https://control.example/.well-known/preview-hub/dev-preview");
  const beforeOutage = previewLookups;
  await invalidate();
  controlOffline = true;
  const recovered = await timed("query", identity, signed);
  assert.equal((await recovered.json()).value, "verified");
  assert.match(recovered.headers.get("server-timing"), /config;dur=\d+;desc="directory"/);
  assert.match(recovered.headers.get("server-timing"), /access;dur=\d+;desc="local"/);
  await request("action", { path: "other:ping" }, auth, 200, "dev-preview");
  await request("mutation", { path: "other:insertAndCheck" }, signed, 200, "dev-preview");
  assert.equal((await request("query", { path: "other:count" }, pub, 200, "dev-preview")).value, 1);
  await request("compute", calculation, signed, 200, "dev-preview");
  await request("compute", calculation, pub, 401, "dev-preview");
  await request("query", identity, { ...pub, Authorization: "Bearer bad" }, 401, "dev-preview");
  const connect = () => mf.dispatchFetch(api + "/v1/projects/dev-preview/ws", {
    headers: { ...signed, Upgrade: "websocket", "x-durango-live-preview-policy": "spoof" },
  });
  const socket = await connect();
  assert.equal(socket.status, 101);
  socket.webSocket.accept();
  socket.webSocket.close();
  assert.equal(previewLookups, beforeOutage);
  await request("compute", { op: "usage" }, auth, 503, "dev-preview");
  const retire = token => mf.dispatchFetch(api + "/v1/internal/projects/retire-preview", {
    method: "POST", headers: { "x-control-plane-secret": token },
    body: JSON.stringify({ projectId: preview.id }),
  });
  assert.equal((await retire("wrong")).status, 401);
  await request("query", identity, signed, 200, "dev-preview");
  assert.deepEqual(await (await retire("test-control")).json(), { retired: true, projectId: preview.id });
  assert.equal((await retire("test-control")).status, 200);
  await request("query", identity, signed, 503, "dev-preview");
  assert.equal((await connect()).status, 503);
  controlOffline = false;
  // The old record is still visible before commit. It cannot re-enrol.
  await request("query", identity, signed, 200, "dev-preview");
  preview.status = "suspended";
  await request("mutation", { path: "other:insertAndCheck" }, signed, 403, "dev-preview");
  const disconnect = await mf.dispatchFetch(api + "/v1/internal/projects/disconnect", {
    method: "POST", headers: { "x-control-plane-secret": "test-control" },
    body: JSON.stringify({ projectId: preview.id, maxShards: 1, suspend: true }),
  });
  assert.equal(disconnect.status, 200);
  const revoked = await timed("query", identity, signed);
  assert.equal(revoked.status, 403);
  assert.equal(revoked.headers.get("server-timing"), null);
  // One registered policy supplies the global hub and two independent shards.
  assert.equal(await runCli(["deploy", "--json"], {
    ...io, env: { ...io.env, ANDROMEDUS_PROJECT: registered.slug },
    fetch: (url, init) => mf.dispatchFetch(String(url), {
      ...init, headers: Object.fromEntries(new Headers(init.headers)), signal: undefined,
    }),
  }), 0);
  await request("query", identity, signed, 200, registered.slug);
  await waitForId(registered);
  const clearRoute = async () => {
    await hints.delete("https://control.example/.well-known/preview-hub/registered");
    await mf.dispatchFetch(api + "/v1/internal/cache/invalidate", {
      method: "POST", headers: { "x-control-plane-secret": "test-control" },
      body: JSON.stringify({ slug: registered.slug }),
    });
  };
  await clearRoute();
  const provisioned = routeReads;
  controlOffline = true;
  for (const hub of ["shard-0", "shard-1", "global"]) {
    const value = await request("query", { ...identity, hub }, signed, 200, registered.slug);
    assert.equal(value.value, "verified");
  }
  await request("mutation", { path:"other:insertAndCheck", hub:"shard-1" }, signed, 200, registered.slug);
  for (const hub of ["shard-0", "shard-1"]) {
    const count = await request("query", { path:"other:count", hub }, signed, 200, registered.slug);
    assert.equal(count.value, hub === "shard-1" ? 1 : 0);
  }
  await request("action", { path:"other:ping" }, auth, 200, registered.slug);
  await request("compute", calculation, signed, 200, registered.slug);
  assert.equal(routeReads, provisioned);
  await request("compute", { op:"usage" }, auth, 503, registered.slug);
  const revokeRoutes = token => mf.dispatchFetch(api + "/v1/internal/projects/retire-routes", {
    method: "POST", headers: { "x-control-plane-secret": token },
    body: JSON.stringify({ projectIds: [registered.id] }),
  });
  assert.equal((await revokeRoutes("invalid")).status, 401);
  assert.deepEqual(await (await revokeRoutes("test-control")).json(), { retired:true, projectIds:[registered.id] });
  await clearRoute();
  await request("query", identity, signed, 503, registered.slug);
  controlOffline = false;
  registered.status = "suspended";
  await request("query", identity, signed, 403, registered.slug);
  const usage = await server.fn.computeUsage();
  assert.equal(usage.reservedCpuMs, 7510);
  assert.equal(usage.attempts, 7);
  await server.fn.setComputeBudget(7510);
  await request("action", { path: "ranked:submit", args: { run: lastRun.run, inputs: "11" } }, signed, 429);
  await request("compute", calculation, signed, 429);
  const queued = { path: "other:upload", expectedSubject: "verified", idempotencyKey: randomUUID() };
  await request("mutation", queued, pub, 401);
  await request("mutation", { ...queued, expectedSubject: "other-user" }, signed, 401);
  await request("mutation", { ...queued, expectedSubject: null }, signed, 401);
  await request("mutation", queued, signed);
  assert((await request("mutation", queued, signed)).deduplicated);
  const docId = (await request("mutation", { path: "other:doc" })).value;
  assert.equal((await request("query", { path: "other:search" })).value[0]._id, docId);
  assert.equal((await request("query", { path: "other:vector" })).value.length, 1);
  await request("query", { path: "other:secret", server: true }, pub, 404);
  await request("mutation", { path: "tasks:create", args: { roomId: "r" } }, pub, 400);
  await request("mutation", { path: "other:rollback" }, pub, 400);
  const failed = await mf.dispatchFetch(api + "/v1/projects/" + slug + "/fn/mutation", {
    method: "POST",
    headers: pub,
    body: JSON.stringify({ path: "other:collide" }),
  });
  assert(failed.status >= 400);
  assert.equal((await request("query", { path: "other:count" })).value, 0);
  assert.equal((await request("action", { path: "other:ping" })).value, true);
  const args = { roomId: "r", title: "test" };
  const create = { path: "tasks:create", args, idempotencyKey: randomUUID() };
  const [a, b] = await Promise.all([request("mutation", create), request("mutation", create)]);
  assert.equal(a.value, b.value);
  await request("mutation", { ...create, args: { ...args, title: "changed" } }, pub, 409);
  const list = await request("query", { path: "tasks:list", args: { roomId: "r" } });
  const group = await client.querySnapshot(
    { list: anyApi.tasks.list, count: anyApi.other.count },
    { list: { roomId: "r" }, count: {} },
  );
  assert.equal(group.list.length, group.count);
  await request(
    "query",
    { path: "@snapshot", args: { calls: [{ name: "forbidden", path: "other:secret" }] } },
    pub,
    400,
  );
  assert.equal(
    await client.mutationWithId(create.idempotencyKey, anyApi.tasks.create, args).then(() => true),
    true,
  );
  // Authenticated and anonymous receipts have separate scopes. Remove the authenticated copy.
  const copy = await client.mutationWithId(create.idempotencyKey, anyApi.tasks.create, args);
  assert.notEqual(copy, a.value);
  await client.mutation(anyApi.tasks.remove, { id: copy });
  assert.equal(list.value.length, 1);
  assert.equal(list.value[0].done, false);
  assert(list.tableSeq.tasks > 0);
  const trace = (await request("logs?traceId=" + list.traceId, undefined, auth)).logs;
  assert.equal(trace.length, 1);
  assert.equal(trace[0].path, "tasks:list");
  assert.equal(trace[0].rowsRead, 1);
  assert.deepEqual(trace[0].readTables, ["tasks"]);
  const toggles = await Promise.all(
    [1, 2].map(() => request("mutation", { path: "tasks:toggle", args: { id: a.value } })),
  );
  assert.notEqual(toggles[0].value.done, toggles[1].value.done);
  assert.equal((await request("mutation", { path: "tasks:toggle", args: { id: a.value } })).value.done, true);
  assert.equal((await request("mutation", { path: "other:insertAndCheck" })).value, "created");
  await request("query", { path: "other:byId" }, pub, 400);
  await request("query", { path: "other:owned" }, pub, 400);
  assert.equal((await request("query", { path: "other:filtered" })).value.length, 1);
  const first = (await request("query", { path: "other:page" })).value;
  const second = (await request("query", { path: "other:page", args: { cursor: first.nextCursor } })).value;
  assert.notEqual(first.items[0]._id, second.items[0]._id);
  assert(second.isDone);
  assert.equal((await request("mutation", { path: "tasks:remove", args: { id: a.value } })).value, true);
  assert.equal((await request("query", { path: "other:count" })).value, 1);
  assert((await request("manifest", undefined, auth)).queries.length > 0);
  assert((await request("logs", undefined, auth)).logs.length > 0);
  const uploaded = await request("action", { path: "workers:upload" });
  const raw = JSON.stringify({ id: uploaded.value });
  const webhook = (body) =>
    mf.dispatchFetch(api + "/v1/projects/" + slug + "/http/stripe", {
      method: "POST",
      headers: { "stripe-signature": createHmac("sha256", secret).update(raw).digest("base64") },
      body,
    });
  assert.equal((await webhook(raw + " ")).status, 403);
  const docsBefore = (await server.fn.query("other:search")).length;
  const accepted = await webhook(raw);
  assert.equal(accepted.status, 202, await accepted.text());
  const workflow = () => server.workflows.get("document-workflow",{hub:"global"});
  for (let i=0; i<50; i++) {
    if ((await workflow())?.waitingEventType === "review") break;
    await new Promise(resolve=>setTimeout(resolve,100));
  }
  assert.equal((await workflow())?.waitingEventType,"review");
  assert.deepEqual(effects, []);
  assert((await server.workflows.sendEvent("document-workflow",{type:"review",payload:true},{hub:"global"})).accepted);
  for (let i = 0; i < 50; i++) {
    if (effects.length === 2 && handoffs.length) break;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  const background = (await request("logs", undefined, auth)).logs.filter((x) =>
    ["queue", "workflow"].includes(x.kind),
  );
  assert.deepEqual(effects, ["document", "summary of document"], JSON.stringify(background));
  assert.equal(background.filter((x) => x.kind === "queue" && x.status === "success").length, 1);
  assert.equal((await workflow()).steps.find(step=>step.name==="retry").attempts,2);
  const { steps } = await workflow();
  const charge = steps.find(step => step.name === "charge");
  assert.equal(charge.attempts, 1);
  assert.equal(charge.status, "failed");
  const compensation = steps.find(step => step.name === "compensate");
  assert.equal(compensation.status, "completed");
  const docs = await server.fn.query("other:search");
  assert.equal(docs.length, docsBefore + 1);
  assert(docs.some(doc => doc._id === compensation.output));
  assert.equal(handoffs.length, 1);
  assert.match(handoffs[0].hub, /^shard-[0-3]$/);
  assert.equal(handoffs[0].queue, "search");
  assert.equal(handoffs[0].messages[0].body.body.id, uploaded.value);
  assert.equal(handoffs[0].messages[0].body.key.length, 64);
  const traceId = accepted.headers.get("x-andromedus-trace");
  assert(traceId);
  const related = await server.fn.logs({traceId,linked:true});
  assert.equal(related.reduce((n, log) => n + (log.providerChargedCents ?? 0), 0), 2);
  assert(related.every(log => Number.isFinite(log.activatedAt)));
  assert.deepEqual(new Set(related.map(log=>log.kind)),new Set(["httpRouter","queue","workflow"]));
  assert.equal(related.filter(log=>log.kind==="httpRouter").length,1);
  const noStoreVersion = randomUUID();
  const withoutStore = {
    ...deployment,
    version: noStoreVersion,
    manifest: { ...deployment.manifest, version: noStoreVersion },
    env: undefined,
    expectedDeployment: deployment.version,
  };
  await request("deploy", { ...withoutStore, env: null }, auth, 400);
  await request("deploy", withoutStore, auth);
  assert.equal(await server.fn.query("other:secret"), secret);
  const versions = await request("release", undefined, auth);
  assert.equal(versions.previous.compatible, true);
  assert.deepEqual(versions.keys, ["PRIVATE"]);
  await request("rollback", { expectedRelease: randomUUID() }, auth, 409);
  const reverted = await request("rollback", { expectedRelease: versions.release }, auth);
  assert.equal(reverted.version, deployment.version);
  await request("rollback", { expectedRelease: versions.release }, auth, 409);
  await request("rollback", { expectedRelease: reverted.release }, auth);
  // Competing publishers have both finished staging against the same version.
  const next = randomUUID();
  const updated = {
    ...deployment,
    expectedDeployment: noStoreVersion,
    version: next,
    manifest: { ...deployment.manifest, version: next },
    env: {},
  };
  await request("deploy", updated, auth);
  assert.equal((await request("release", undefined, auth)).previous, null);
  const competingVersion = randomUUID();
  await request(
    "deploy",
    { ...updated, version: competingVersion, manifest: { ...updated.manifest, version: competingVersion } },
    auth,
    409,
  );
  assert.equal((await request("action", { path: "other:ping" })).value, false);
  assert.equal((await request("query", { path: "other:count" }, pub, 200, "sibling")).value, 0);
  console.log(
    "Hosted functions passed on workerd: CLI deploy, SDK calls, auth, validation, rollback, receipts, CRUD, search, pagination, storage, traces.",
  );
} finally {
  await mf.dispose();
  rmSync(cwd, { recursive: true, force: true });
}
