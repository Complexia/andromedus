import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { anyApi } from "./functions.js";
import { createLiveClient } from "./client.js";
import { createClientToken, createLiveServer } from "./server.js";
import { startLocalDevServer, type LocalDevServer } from "./dev-server.js";

const fixture = `
  import { action, compute, internalCompute } from "./_generated/server";
  import { v } from "andromedus/values";
  import { isMainThread } from "node:worker_threads";
  import { add } from "../shared";
  export const task = compute({
    cpu: "2s",
    args: { value: v.number() },
    handler: async (ctx, { value }) => {
      if (value === -1) throw new Error("rejected");
      await ctx.progress(45);
      if (value === -2) while (true) { /* terminate worker on cancel */ }
      if (value === 0) await new Promise(resolve => setTimeout(resolve, 120));
      return { value: add(value), userId: ctx.userId, isMainThread };
    }
  });
  export const hidden = internalCompute({ cpu: "1s", args: {}, handler: ctx => ctx.userId });
  export const ordinary = action({ args: {}, handler: () => null });
`;

async function connect(dev: LocalDevServer, id: string) {
  const token = await createClientToken({ secret: dev.credentials.signingSecret, user: { id }, expiresInSeconds: 600 });
  return createLiveClient({ url: dev.url, project: dev.project, publishableKey: dev.credentials.publishableKey, token });
}

async function until(client: Awaited<ReturnType<typeof connect>>, id: string, expected: "completed" | "failed" | "progress") {
  const end = Date.now() + 5000;
  do {
    const job = await client.jobs.get(id);
    if (job.status === expected || (expected === "progress" && job.progress === 45)) return job;
    if (job.status === "failed") throw new Error(job.error);
    await new Promise(resolve => setTimeout(resolve, 15));
  } while (Date.now() < end);
  throw new Error("Timed out waiting for compute");
}

for (const storageBackend of ["sqlite", "json"] as const) {
  test(`local compute (${storageBackend}) runs off-thread, scopes jobs and recovers an interrupted attempt`, async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-compute-"));
    const dir = join(cwd, "andromedus");
    mkdirSync(dir);
    writeFileSync(join(dir, "race.ts"), fixture);
    writeFileSync(join(cwd, "shared.ts"), "export const add = (n: number) => n + 1;");
    const start = () => startLocalDevServer({ cwd, project: "test", port: 0, storageBackend, tickIntervalMs: 0 });
    let dev = await start();
    let ada = await connect(dev, "ada");
    const bob = await connect(dev, "bob");
    const open = createLiveClient({ url: dev.url, project: dev.project, publishableKey: dev.credentials.publishableKey });
    const server = () => createLiveServer({ url: dev.url, project: dev.project, secretKey: dev.credentials.secretKey });
    try {
      expect(dev.backend?.getManifest().errors).toEqual([]);
      expect(dev.backend?.getManifest().actions.find(a => a.name === "task")?.computeCpuMs).toBe(2000);
      const ref = anyApi.race.task;
      expect(await server().fn.computeUsage()).toMatchObject({ attempts: 0, dailyCpuMs: 300000 });
      await server().fn.setComputeBudget(2000);
      expect(await ada.compute(ref, { value: 2 })).toEqual({ value: 3, userId: "ada", isMainThread: false });
      expect(await server().fn.computeUsage()).toMatchObject({ attempts: 1, reservedCpuMs: 2000 });
      await expect(ada.jobs.start(ref, { value: 10 })).rejects.toMatchObject({ code: "limit_exceeded" });
      await expect(ada.compute(ref, { value: 10 })).rejects.toMatchObject({ code: "limit_exceeded" });
      await server().fn.setComputeBudget(60000);
      await expect(open.compute(anyApi.race.hidden, {})).rejects.toMatchObject({ code: "not_found" });
      await expect(ada.compute(anyApi.race.hidden, {})).rejects.toMatchObject({ code: "not_found" });
      await expect(ada.jobs.start(anyApi.race.hidden, {})).rejects.toMatchObject({ code: "not_found" });
      expect(await server().fn.compute("race:hidden", {})).toBeNull();
      await expect(ada.compute(ref, { value: "wrong" })).rejects.toMatchObject({ code: "invalid" });
      await expect(ada.compute(anyApi.race.ordinary, {})).rejects.toMatchObject({ code: "not_found" });
      await expect(ada.action(ref, { value: 1 })).rejects.toMatchObject({ code: "invalid" });
      const startJob = () => ada.jobs.start(ref, { value: -2 }, { idempotencyKey: "run" });
      const job = await startJob();
      expect((await startJob()).id).toBe(job.id);
      await expect(ada.jobs.start(ref, { value: 1 }, { idempotencyKey: "run" })).rejects.toMatchObject({ code: "conflict" });
      await expect(bob.jobs.get(job.id)).rejects.toMatchObject({ code: "not_found" });
      await expect(bob.jobs.cancel(job.id)).rejects.toMatchObject({ code: "not_found" });
      await until(ada, job.id, "progress");
      expect((await ada.jobs.cancel(job.id)).status).toBe("canceled");
      const failed = await ada.jobs.start(ref, { value: -1 });
      expect(await until(ada, failed.id, "failed")).toMatchObject({ attempts: 1 });
      const restart = await ada.jobs.start(ref, { value: 0 });
      expect(restart.status).toBe("running");
      ada.dispose();
      await dev.close();
      dev = await start();
      ada = await connect(dev, "ada");
      expect(await until(ada, restart.id, "completed")).toMatchObject({
        attempts: 2, progress: 100, result: { value: 1, userId: "ada", isMainThread: false },
      });
      expect((await startJob()).status).toBe("canceled");
      expect(await server().fn.computeUsage()).toMatchObject({ attempts: 7, dailyCpuMs: 60000, reservedCpuMs: 13000 });
    } finally {
      ada.dispose();
      open.dispose();
      bob.dispose();
      await dev.close();
      rmSync(cwd, { recursive: true, force: true });
    }
  }, 15_000);
}

test("a queued job cannot move to a changed shared module on restart", async () => {
  const cwd = mkdtempSync(join(tmpdir(), "andromedus-compute-fence-"));
  const dir = join(cwd, "andromedus");
  mkdirSync(dir);
  writeFileSync(join(dir, "race.ts"), fixture);
  writeFileSync(join(cwd, "shared.ts"), "export const add = (n: number) => n + 1;");
  const start = () => startLocalDevServer({ cwd, project: "test", port: 0, tickIntervalMs: 0 });
  let dev = await start();
  let ada = await connect(dev, "ada");
  try {
    const ref = anyApi.race.task;
    await ada.jobs.start(ref, { value: -2 });
    await ada.jobs.start(ref, { value: -2 });
    const job = await ada.jobs.start(ref, { value: 123 });
    expect(job.status).toBe("queued");
    ada.dispose();
    await dev.close();
    writeFileSync(join(cwd, "shared.ts"), "export const add = (n: number) => n + 2;");
    dev = await start();
    ada = await connect(dev, "ada");
    expect(await ada.jobs.get(job.id)).toMatchObject({ status: "failed", attempts: 0 });
    expect(await ada.compute(ref, { value: 123 })).toMatchObject({ value: 125 });
  } finally {
    ada.dispose();
    await dev.close();
    rmSync(cwd, { recursive: true, force: true });
  }
});
