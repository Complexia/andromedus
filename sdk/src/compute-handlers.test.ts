import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { bundleFunctions } from "./bundle.js";
import { runCli } from "./cli.js";
import { runCodegen } from "./codegen.js";
import { stageAndLoadFunctions, type BackendManifest } from "./dev-functions.js";
import { type ApiFromModules, type ComputeReference, type RegisteredFunction } from "./functions.js";
import { runCompute, runHosted } from "./hosted.js";
import { action, anyApi, compute, createLiveServer, internalCompute, mutation, query, v } from "./server.js";

test("compute preserves argument types and validators, with no normal action capabilities", async () => {
  const check = compute({
    cpu: "2s",
    args: { lap: v.number() },
    returns: v.number(),
    handler: async (ctx, { lap }) => {
      expect(Object.keys(ctx).sort()).toEqual(["progress", "userId"]);
      expect(ctx.userId).toBe("driver");
      await ctx.progress(75);
      return lap + 1;
    },
  });
  const api = anyApi as ApiFromModules<{ race: { check: typeof check } }>;
  const ref: ComputeReference<{ lap: number }, number> = api.race.check;
  expect(ref._path).toBe("race:check");
  expect(check.computeCpuMs).toBe(2000);
  expect(compute({ cpu: "30s", handler: () => null }).computeCpuMs).toBe(30_000);
  for (const cpu of ["0ms", "31000ms", "31s", "1.5s", "-1s", "1m", "2", 2, undefined]) {
    expect(() => compute({ cpu: cpu as "1s", handler: () => null })).toThrow();
  }
  const handlers = new Map<string, RegisteredFunction>([
    ["race:check", check],
    ["race:private", internalCompute({ cpu: "1s", handler: () => 41 })],
    ["race:relay", action(async ctx => ctx.runAction(ref, { lap: 2 }))],
    ["race:bad", compute({ cpu: "1ms", returns: v.number(), handler: () => "bad" as any })],
  ]);
  const input = { path: "race:check", userId: "driver", args: { lap: 2 } };
  const updates: number[] = [];
  const report = async (n: number) => { updates.push(n); };
  expect(JSON.parse(await runCompute(handlers, input, report))).toEqual({ value: 3 });
  expect(updates).toEqual([75]);
  await expect(runCompute(handlers, { ...input, path: "race:private" }, report)).rejects.toThrow();
  expect(JSON.parse(await runCompute(handlers, {
    ...input, userId: null, path: "race:private",
  }, report))).toEqual({ value: 41 });
  await expect(runCompute(handlers, { ...input, args: {} }, report)).rejects.toThrow();
  await expect(runCompute(handlers, { ...input, path: "race:bad" }, report)).rejects.toThrow();
  await expect(runCompute(handlers, { ...input, path: "race:relay" }, report)).rejects.toThrow();
  const deny = async () => { throw Error("Unexpected RPC"); };
  for (const path of ["race:check", "race:relay"]) {
    await expect(runHosted(handlers, null, {
      path, args: { lap: 2 }, user: null, kind: "action", server: true, env: {},
    }, deny, deny)).rejects.toThrow("Function not found");
  }
});

test("only hosted actions may dispatch typed compute references through the hub", async () => {
  const verify = internalCompute({
    cpu: "500ms",
    args: { ticks: v.number() },
    handler: (ctx, { ticks }) => ({ driver: ctx.userId, score: ticks + 1 }),
  });
  const ordinary = action(() => null);
  const internal = anyApi as ApiFromModules<{ race: { verify: typeof verify; ordinary: typeof ordinary } }>;
  const submit = action(async ctx => {
    if (false) {
      // @ts-expect-error Compute requires a compute reference.
      await ctx.runCompute(internal.race.ordinary);
      // @ts-expect-error The required argument must be a number.
      await ctx.runCompute(internal.race.verify, { ticks: "fake" });
    }
    const result = await ctx.runCompute(internal.race.verify, { ticks: 4 });
    const score: number = result.score;
    return { driver: result.driver, score };
  });
  const handlers = new Map<string, RegisteredFunction>([
    ["race:verify", verify],
    ["race:submit", submit],
    ["race:read", query(ctx => "runCompute" in ctx)],
    ["race:write", mutation(ctx => "runCompute" in ctx)],
  ]);
  const input = { path: "race:submit", args: {}, user: { id: "driver" }, server: false, env: {} };
  const deny = async () => { throw Error("Unexpected RPC"); };
  const result = await runHosted(handlers, null, { ...input, kind: "action" }, deny, async request => {
    const op = JSON.parse(request);
    expect(op).toEqual({ op: "compute", path: "race:verify", args: { ticks: 4 } });
    const raw = await runCompute(handlers, {
      path: op.path, args: op.args, userId: input.user.id, allowInternal: true,
    }, deny);
    return JSON.stringify(JSON.parse(raw).value);
  });
  expect(JSON.parse(result)).toEqual({ value: { driver: "driver", score: 5 } });
  for (const [kind, path] of [["query", "race:read"], ["mutation", "race:write"]] as const) {
    const raw = await runHosted(handlers, null, { ...input, kind, path }, deny, deny);
    expect(JSON.parse(raw).value).toBe(false);
  }
});

test("server compute operations use the global endpoint and unwrap results", async () => {
  const seen: unknown[] = [];
  const server = createLiveServer({
    project: "example",
    url: "https://example.test",
    secretKey: randomUUID(),
    fetch: async (url, init) => {
      expect(String(url)).toEndWith("/fn/compute");
      const body = JSON.parse(String(init?.body));
      seen.push(body);
      return Response.json({ value: body.op === "run" ? 42 : { dailyCpuMs: body.dailyCpuMs ?? 1500 } });
    },
  });
  expect(await server.fn.compute("race:check", { x: 7 })).toBe(42);
  expect((await server.fn.computeUsage()).dailyCpuMs).toBe(1500);
  expect((await server.fn.setComputeBudget(0)).dailyCpuMs).toBe(0);
  expect(seen).toEqual([
    { op: "run", path: "race:check", args: { x: 7 } },
    { op: "usage" },
    { op: "configure", dailyCpuMs: 0 },
  ]);
});

test("stages and bundles a WebAssembly compute handler, including the budget in its deployment", async () => {
  const root = mkdtempSync(join(tmpdir(), "andromedus-wasm-"));
  const cwd = join(root, "game");
  const functionsDir = join(cwd, "andromedus");
  // (module (func (export "add") (param i32 i32) (result i32) local.get 0 local.get 1 i32.add))
  const bytes = Buffer.from("0061736d0100000001070160027f7f017f030201000707010361646400000a09010700200020016a0b", "hex");
  try {
    mkdirSync(functionsDir, { recursive: true });
    writeFileSync(join(cwd, "add.wasm"), bytes);
    writeFileSync(join(functionsDir, "race.ts"), `
      import { compute } from "./_generated/server";
      import add from "../add.wasm";
      export const check = compute({ cpu: "250ms", handler: () => new WebAssembly.Instance(add).exports.add(40, 2) });
    `);
    runCodegen(functionsDir);
    const loaded = await stageAndLoadFunctions({ cwd, functionsDir, revision: 1 });
    expect(loaded.errors).toEqual([]);
    const result = await runCompute(loaded.functions, {
      path: "race:check", args: {}, userId: null,
    }, async () => {});
    expect(JSON.parse(result)).toEqual({ value: 42 });
    const lines: string[] = [];
    expect(await runCli(["fn", "list", "--json"], {
      cwd, env: {}, stdout: line => lines.push(line),
    })).toBe(0);
    const manifest: BackendManifest = JSON.parse(lines.join("")).manifest;
    expect(manifest.actions[0]).toMatchObject({ path: "race:check", computeCpuMs: 250 });
    const inputs = new Set<string>();
    const code = await bundleFunctions(functionsDir, manifest, inputs, loaded.sharedFiles);
    expect(code).toStartWith("/*andromedus-wasm-v1:" + bytes.toString("base64") + "*/\n");
    expect(code).toContain("compute-0.wasm");
    expect(code).toContain("runCompute(");
    expect([...inputs].some(file => file.endsWith("add.wasm"))).toBe(true);
    await expect(bundleFunctions(functionsDir, manifest, inputs, new Set())).rejects.toThrow("not staged");
    rmSync(join(cwd, "add.wasm"));
    writeFileSync(join(root, "outside.wasm"), bytes);
    symlinkSync(join(root, "outside.wasm"), join(cwd, "add.wasm"));
    const blocked = await stageAndLoadFunctions({ cwd, functionsDir, revision: 2 });
    expect(blocked.errors.some(e => e.file === "../add.wasm")).toBe(true);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
