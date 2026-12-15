import {
  getFunctionPath,
  type HttpRouter,
  type RegisteredWorkflow,
  type RegisteredQueue,
} from "./functions.js";
import { validateArgs, validateReturn } from "./values.js";

type Data = Record<string, any>;
type Call = (request: string) => Promise<string>;

export function hostedServices(call: Call) {
  async function invoke(op: string, data: Data) {
    return JSON.parse(await call(JSON.stringify({ ...data, op })));
  }
  function schedule(runAt: number, ref: Parameters<typeof getFunctionPath>[0], args = {}, options = {}) {
    return invoke("schedule", { runAt, name: getFunctionPath(ref), args, options });
  }
  return {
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
  let pending: Data | undefined;
  const suspend = {};
  async function step(name: string, kind: string, handler: () => unknown) {
    if (pending) throw suspend;
    const saved = JSON.parse(await call(JSON.stringify({ op: "checkpoint", name, kind })));
    if (saved.done) return saved.value;
    pending = { name, kind, value: await handler() };
    throw suspend;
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

    do: (name: string, fn: () => unknown, options?: unknown) => {
      if (options) throw new Error("Hosted step options are unsupported.");
      return step(name, "do", fn);
    },
    sleep: (name: string, ms: number) => step(name, "sleep", () => Date.now() + ms),
    sleepUntil: (name: string, time: Date | number) => step(name, "sleep", () => Number(time)),
  };
  try {
    const value = await fn.handler({ ...ctx, step: steps, instanceId: args.id }, params);
    if (!pending) return { output: await validateReturn(fn.returnsValidator as any, value) };
  } catch (error) {
    if (error !== suspend) throw error;
  }
  return { pending };
}
