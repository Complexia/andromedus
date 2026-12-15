// bun scripts/benchmark-usage.ts. No credentials, network, sleeps or production writes.
// Simulated time and memory KV exercise the real ledger and batching logic.
// Model the first gauge publication per hub and two checkpoint writes per queued report.
import assert from "node:assert/strict";
import { accountOperation, type UsageAccount, type Operation, type AdmissionResult } from "../src/account-usage";
import { UsageBatch } from "../src/usage-batch";

function createAccount(tier: UsageAccount["tier"]) {
  const data = new Map<string, unknown>();
  let writes = 0;
  const account: UsageAccount = { owner: "bench", revision: 1, tier, mode: "enforce" };
  const kv = {
    get: (key: string) => structuredClone(data.get(key)),
    put: (key: string, value: unknown) => { writes++; data.set(key, structuredClone(value)); },
    delete: (key: string) => { writes++; return data.delete(key); },
    list: () => { throw new Error("unexpected list"); },
  } as SyncKvStorage;
  function run(op: Operation, source: string, now: number) {
    return accountOperation(kv, { account, op, source }, Date.UTC(2026, 0, 1) + now);
  }
  return { account, run, writes: () => writes };
}

async function reads(hubs: number, interval: number, requests = 10_000) {
  const { account, run, writes } = createAccount("free");
  let now = 0, reports = 0, queued = 0;
  const published = new Set<string>();
  const timers: { due: number; run: () => Promise<void> }[] = [];
  async function advance(target: number) {
    while (timers.length && timers[0]!.due <= target) {
      const job = timers.shift()!;
      now = job.due;
      await job.run();
    }
    now = target;
  }
  const batch = Array.from({ length: hubs }, () => new UsageBatch(
    async (_, source, op) => run(op, source, now) as AdmissionResult,
    async (_, source, op) => {
      reports++;
      if (op.window && published.has(source)) run({ ...op, direct: true, snapshot: undefined }, source, now);
      else {
        run({ ...op, sequence: ++queued }, source, now);
        published.add(source);
      }
    },
    (callback, delay) => {
      timers.push({ due: now + delay, run: callback });
      timers.sort((a, b) => a.due - b.due);
    }, () => now));
  for (let i = 0; i < requests; i++) {
    await advance(Math.floor(i / hubs) * interval);
    const hub = batch[i % hubs]!;
    const b = await hub.begin(account, i % hubs + ":global", { requests: 1, hubRequests: 1 }, 0);
    await hub.finish(b, { kind: "report", units: { rowsRead: 5, activeMs: 1 }, snapshot: { database: 0 } });
  }
  await advance(now + 200000);
  const total = writes() + queued * 2;
  const statement = run({ kind: "summary" }, "", now);
  assert("units" in statement);
  assert.equal(statement.units!.requests, requests);
  assert.equal(statement.units!.rowsRead, requests * 5);
  console.log({ hubs, interval, requests, reports, writes: total, writesPerMillion: Math.round(total * 1e6 / requests) });
}
for (const [hubs, interval] of [[1, 0], [1, 10], [10, 100], [100, 1000], [100, 10000]] as const)
  await reads(hubs, interval);
await reads(100, 1000, 100000);
for (const sockets of [10_000, 50_000]) {
  const { run, writes } = createAccount(sockets === 10000 ? "pro" : "scale");
  const source = (i: number) => i % 100 + ":ws:" + i;
  const begin = performance.now();
  for (let i = 0; i < sockets; i++) run({ kind: "admit", connect: true }, source(i), i);
  assert.throws(() => run({ kind: "admit", connect: true }, source(sockets), sockets), /connection/);
  for (let i = 0; i < sockets; i++) run({ kind: "report", units: {}, snapshot: { sockets: 0 } }, source(i), sockets + i);
  const result = run({ kind: "summary" }, "", sockets * 2);
  assert("connections" in result && result.connections === 0);
  console.log({ simulatedSockets: sockets, writes: writes(), localMs: Math.round(performance.now() - begin) });
}
