import { expect, test } from "bun:test";
import { defineWorkflow } from "./functions";
import { runHandler } from "./hosted-handlers";

test("yielding a successful step never unwinds application catch or finally", async () => {
  const effects: string[] = [];
  const workflow = defineWorkflow({
    handler: async ({ step }) => {
      try {
        const value = await step.do("charge", () => {
          effects.push("charge");
          return 42;
        });
        await step.sleep("pause", 10);
        return value;
      } catch {
        effects.push("refund");
        return -1;
      } finally {
        effects.push("cleanup");
      }
    },
  });
  const saved = new Map<string, unknown>();
  const run = () =>
    runHandler(workflow, {}, { id: "trial", params: {} }, async (input) => {
      const { name } = JSON.parse(input);
      return JSON.stringify({ done: saved.has(name), value: saved.get(name) });
    });
  expect(await run()).toMatchObject({ pending: { name: "charge", value: 42 } });
  expect(effects).toEqual(["charge"]);
  saved.set("charge", 42);
  expect(await run()).toMatchObject({ pending: { name: "pause" } });
  expect(effects).toEqual(["charge"]);
  saved.set("pause", null);
  expect(await run()).toEqual({ output: 42 });
  expect(effects).toEqual(["charge", "cleanup"]);
});

test("a failed step without retries checkpoints once before catch can compensate", async () => {
  const effects: string[] = [];
  const workflow = defineWorkflow({
    handler: async ({ step }) => {
      try {
        await step.do("charge", () => {
          effects.push("charge");
          throw new Error("sensitive detail");
        });
        return "unexpected";
      } catch (error) {
        expect((error as Error).message).toBe("Workflow step failed.");
        return await step.do("refund", () => {
          effects.push("refund");
          return "refunded";
        });
      }
    },
  });
  const saved = new Map<string, unknown>();
  const run = () =>
    runHandler(workflow, {}, { id: "i", params: {} }, async (request) =>
      JSON.stringify(saved.get(JSON.parse(request).name) ?? { done: false }),
    );
  expect(await run()).toEqual({ pending: { name: "charge", kind: "do", retry: { limit: 0 } } });
  expect(effects).toEqual(["charge"]);
  saved.set("charge", { done: true, failed: true });
  expect(await run()).toEqual({ pending: { name: "refund", kind: "do", value: "refunded" } });
  saved.set("refund", { done: true, value: "refunded" });
  expect(await run()).toEqual({ output: "refunded" });
  expect(effects).toEqual(["charge", "refund"]);
});
