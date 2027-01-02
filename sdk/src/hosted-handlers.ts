import {
  getFunctionPath,
  type HttpRouter,
  type RegisteredWorkflow,
  type WorkflowStepRetryOptions,
  type RegisteredQueue,
} from "./functions.js";
import { validateArgs, validateReturn } from "./values.js";
import type { DirectGrant, SignedSlot } from "./session-codec.js";

type Data = Record<string, any>;
type Call = (request: string) => Promise<string>;

export function hostedServices(call: Call, stage?: (data: string | null, until: number, waitMs?: number) => void) {
  let inline = false;
  async function invoke(op: string, data: Data) {
    return JSON.parse(await call(JSON.stringify({ ...data, op })));
  }
  function schedule(runAt: number, ref: Parameters<typeof getFunctionPath>[0], args = {}, options = {}) {
    return invoke("schedule", { runAt, name: getFunctionPath(ref), args, options });
  }
  return {
    __session: {
      grant: (path: string, publicKey: string) => invoke("sessionGrant", { path, publicKey }),
      verify: (grants: (DirectGrant | null)[]) => invoke("sessionVerify", { grants }),
      collect: (group: string, waitMs: number, slots: SignedSlot[]) =>
        invoke("sessionCollect", { group, waitMs, slots }),
      async read(room: string, expectedHub: string, receipt: boolean | "batch" = false) {
        if (receipt === "batch") {
          const frame = await invoke("sessionRead", { room, expectedHub, inline: true, batch: true });
          if (!stage || !frame.inline || frame.slot === undefined) throw Error("Upgrade the session runtime");
          inline = true;
          return frame;
        }
        // Older Workers inline only the authoritative sessions table.
        const frame = await invoke("sessionRead", { room, expectedHub, inline: !!stage && !receipt });
        inline = frame.inline === true;
        return frame;
      },
      async write(data: string | null, until: number, waitMs?: number) {
        if (inline && stage) return stage(data, until, waitMs);
        if (waitMs !== undefined) throw Error("Upgrade the session runtime");
        await invoke("sessionWrite", { data, until });
      },
    },
    scheduler: {
      runAt: (when: number | Date, ...args: ParametersAfterTime) => schedule(Number(when), ...args),
      runAfter: (ms: number, ...args: ParametersAfterTime) => schedule(Date.now() + ms, ...args),
    },
    queues: {
      send: (name: string, body: unknown, options = {}) => invoke("enqueue", { name, body, options }),
    },
    workflows: { create: (name: string, options = {}) => invoke("start", { name, options }) },
    ai: { generate: (input: Data) => invoke("ai", { input }) },
    email: { send: (input: Data) => invoke("email", { input }) },
  };
}
type ParametersAfterTime = [Parameters<typeof getFunctionPath>[0], object?, object?];

export async function runHandler(
  fn: HttpRouter | RegisteredWorkflow | RegisteredQueue,
  ctx: any,
  args: Data,
  call: Call,
) {
  if (fn.kind === "httpRouter") {
    const match = fn.match(args.method, new URL(args.url).pathname);
    if (!match) return { status: 404, body: "Route not found." };
    const request = new Request(args.url, { method: args.method, headers: args.headers, body: args.body });
    const response = await match.route.handler.handler({ ...ctx, params: match.params }, request);
    return {
      status: response.status,
      body: await response.text(),
      type: response.headers.get("content-type"),
    };
  }
  if (fn.kind === "queue") {
    const body = fn.argsValidator ? await validateReturn(fn.argsValidator as any, args.body) : args.body;
    await fn.handler(ctx, { ...args, body } as any);
    return null;
  }
  const params = await validateArgs(fn.argsValidator as any, args.params);
  // Yield after one new step. The host saves the checkpoint in the same
  // transaction as this slice's writes before resuming from the beginning.
  // Settle the outer invocation without throwing through the user's catch or
  // finally. The suspended continuation is unreachable once the slice ends.
  let yieldStep!: (slice: { pending: Data }) => void;
  const checkpoint = new Promise<{ pending: Data }>((resolve) => {
    yieldStep = resolve;
  });
  let running = false;
  async function step(
    name: string,
    kind: string,
    handler: () => unknown,
    retries?: WorkflowStepRetryOptions,
  ) {
    if (running) throw new Error("Workflow steps must be awaited sequentially.");
    running = true;
    const saved = JSON.parse(await call(JSON.stringify({ op: "checkpoint", name, kind })));
    if (saved.done) {
      running = false;
      if (saved.failed)
        throw new Error(kind === "waitForEvent" ? "Workflow event timed out." : "Workflow step failed.");
      return saved.value;
    }
    try {
      const value = await handler();
      yieldStep({ pending: { name, kind, value } });
    } catch {
      // A zero-retry failure still needs a durable boundary. Let the host
      // discard this attempt before replay enters application catch/finally.
      yieldStep({ pending: { name, kind, retry: retries ?? { limit: 0 } } });
    }
    return new Promise<never>(() => {});
  }
  const steps = {
    sendToShard: (name: string, target: Data) =>
      step(name, "shard", async () =>
        JSON.parse(
          await call(
            JSON.stringify({
              op: "shard",
              name,
              queue: target.queue,
              shardKey: target.shardKey,
              body: target.body,
            }),
          ),
        ),
      ),

    do: (
      name: string,
      fn: () => unknown,
      options?: { retries?: WorkflowStepRetryOptions; timeoutMs?: number },
    ) => {
      if (options?.timeoutMs !== undefined) throw new Error("Custom hosted step timeouts are unsupported.");
      return step(name, "do", fn, options?.retries);
    },
    waitForEvent: (name: string, options: { type: string; timeoutMs?: number }) =>
      step(name, "waitForEvent", () => options),
    sleep: (name: string, ms: number) => step(name, "sleep", () => Date.now() + ms),
    sleepUntil: (name: string, time: Date | number) => step(name, "sleep", () => Number(time)),
  };
  const completion = (async () => {
    const value = await fn.handler({ ...ctx, step: steps, instanceId: args.id }, params);
    return { output: await validateReturn(fn.returnsValidator as any, value) };
  })();
  return Promise.race([completion, checkpoint]);
}
