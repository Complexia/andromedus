import { expect, test } from "bun:test";
import { AndromedusClient, makeFunctionReference, type ComputeJob } from "./index.js";

const config = { url: "https://example.invalid", project: "race", publishableKey: "pk-owned" };
const ref = makeFunctionReference<"action", { ticks: number }, number>("race:verify");
const job = {
  id: "a", status: "queued", progress: 0, attempts: 0, createdAt: 1, updatedAt: 1,
} satisfies ComputeJob;
const wait = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

test("Compute uses the authenticated global HTTP endpoint and typed IDs for each operation", async () => {
  const requests: unknown[] = [];
  const client = new AndromedusClient({
    ...config, transport: "ws", shardKey: "room", getToken: () => "generated",
    fetch: async (url, init) => {
      expect(String(url)).toBe("https://example.invalid/v1/projects/race/fn/compute");
      expect(init?.method).toBe("POST");
      const headers = new Headers(init?.headers);
      expect(headers.get("authorization")).toBe("Bearer generated");
      expect(headers.get("x-andromedus-publishable-key")).toBe(config.publishableKey);
      const body = JSON.parse(String(init?.body));
      requests.push(body);
      return Response.json({ value: body.op === "run" ? 123 :
        body.op === "cancel" ? { ...job, status: "canceled" } : job });
    },
  });
  const result: number = await client.compute(ref, { ticks: 1 });
  expect(result).toBe(123);
  const queued = await client.jobs.start(ref, { ticks: 2 }, { idempotencyKey: "lap" });
  const read: ComputeJob<number> = await client.jobs.get(queued.id);
  expect(read).toEqual(job);
  expect((await client.jobs.cancel(queued.id)).status).toBe("canceled");
  expect(requests).toEqual([
    { op: "run", path: "race:verify", args: { ticks: 1 } },
    { op: "start", path: "race:verify", args: { ticks: 2 }, idempotencyKey: "lap" },
    { op: "get", id: "a" },
    { op: "cancel", id: "a" },
  ]);
  client.dispose();
});

test("Compute never blindly repeats a job or a synchronous call after a lost response", async () => {
  let calls = 0;
  const client = new AndromedusClient({ ...config, fetch: async () => { calls++; throw Error("lost"); } });
  await expect(client.jobs.start(ref, { ticks: 1 }, { idempotencyKey: " " })).rejects.toMatchObject({ code: "invalid" });
  await expect(client.jobs.start(ref, { ticks: 1 })).rejects.toMatchObject({ code: "network" });
  await expect(client.compute(ref, { ticks: 1 })).rejects.toMatchObject({ code: "network" });
  expect(calls).toBe(2);
  client.dispose();
});

test("Compute watcher recovers from transient failure and stops on terminal state", async () => {
  let reads = 0;
  const client = new AndromedusClient({ ...config, fetch: async () => {
    reads++;
    if (reads === 1) throw Error("offline");
    return Response.json({ value: reads === 2 ? job : { ...job, status: "completed", result: 42 } });
  } });
  const seen: string[] = [];
  await new Promise<void>((resolve, reject) => {
    client.jobs.watch("a", next => {
      seen.push(next.status);
      if (next.status === "completed") resolve();
    }, reject);
  });
  await wait(300);
  expect(seen).toEqual(["queued", "completed"]);
  expect(reads).toBe(3);
  client.dispose();
});

test("Compute discards a pending response and cancels active watches after a session switch", async () => {
  const done: Array<(res: Response) => void> = [];
  const signals: AbortSignal[] = [];
  const client = new AndromedusClient({ ...config, token: "old", fetch: async (_, init) => {
    if (init?.signal) signals.push(init.signal);
    return new Promise<Response>(resolve => done.push(resolve));
  } });
  const stale = client.compute(ref, { ticks: 1 });
  let leaked = false;
  const unsubscribe = client.jobs.watch(job.id, () => { leaked = true; });
  await client.setToken("new");
  expect(signals[0]?.aborted).toBe(true);
  done[0]?.(Response.json({ value: 42 }));
  done[1]?.(Response.json({ value: job }));
  await expect(stale).rejects.toMatchObject({ code: "unauthorized" });
  await wait(10);
  expect(leaked).toBe(false);
  unsubscribe();
  client.dispose();
});

test("Compute watchers abort in-flight reads on unsubscribe or client disposal", () => {
  let signal: AbortSignal | null | undefined;
  const client = new AndromedusClient({ ...config, fetch: async (_, init) => {
    signal = init?.signal;
    return Response.json({ value: job });
  } });
  const stop = client.jobs.watch(job.id, () => {});
  stop();
  expect(signal?.aborted).toBe(true);
  client.jobs.watch(job.id, () => {});
  client.dispose();
  expect(signal?.aborted).toBe(true);
});

test("Compute watcher never replays a status read after unsubscription during token resolution", async () => {
  let issue!: (token: string) => void;
  let requests = 0;
  const client = new AndromedusClient({
    ...config,
    getToken: () => new Promise<string>(resolve => { issue = resolve; }),
    fetch: async () => {
      requests++;
      return Response.json({ value: job });
    },
  });
  const stop = client.jobs.watch(job.id, () => {});
  stop();
  issue("generated");
  await wait(10);
  expect(requests).toBe(0);
  client.dispose();
});
