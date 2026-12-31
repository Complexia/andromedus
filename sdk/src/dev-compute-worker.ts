// Each trusted local invocation gets a fresh worker. This keeps the server
// responsive while user code runs, but does not sandbox local project code.
import { parentPort } from "node:worker_threads";
import { runCompute } from "./hosted.js";
import type { ComputeAttempt } from "./dev-compute.js";

async function execute({ target, input, server, maxBytes }: ComputeAttempt) {
  const fn = (await import(target.moduleUrl))[target.exportName];
  if (!server && fn?.visibility !== "public") throw new Error("Unknown compute handler.");
  const threadCPU = (
    process as typeof process & {
      threadCpuUsage?: (start?: NodeJS.CpuUsage) => NodeJS.CpuUsage;
    }
  ).threadCpuUsage;
  const start = threadCPU?.();
  let last = 0;
  let updates = 0;
  const result = await runCompute(new Map([[input.path, fn]]), { ...input, allowInternal: server }, async (percent) => {
    // Bound cross-thread traffic even when progress is reported every tick.
    if (++updates > 100) throw new Error("Too many progress updates.");
    if (percent > last) {
      last = percent;
      parentPort!.postMessage({ progress: percent });
    }
  });
  if (threadCPU && start) {
    const { user, system } = threadCPU(start);
    if (user + system > target.cpuMs * 1000) {
      parentPort!.postMessage({ error: "Compute CPU budget exceeded.", code: "timeout" });
      return;
    }
  }
  if (Buffer.byteLength(result) > maxBytes + 10) {
    parentPort!.postMessage({ error: "Compute result exceeds payload limit.", code: "payload_too_large" });
    return;
  }
  parentPort!.postMessage({ result });
}

parentPort!.once("message", (attempt: ComputeAttempt) => {
  execute(attempt).catch((err) => {
    parentPort!.postMessage({
      error: err instanceof Error ? err.message.slice(0, 512) : "Compute failed.",
      code: "invalid",
    });
  });
});
parentPort!.postMessage({ ready: true });
