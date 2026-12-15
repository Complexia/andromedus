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

test("real step failures reach application error handling", async () => {
  const workflow = defineWorkflow({
    handler: async ({ step }) => {
      try {
        await step.do("charge", () => {
          throw new Error("declined");
        });
        return "unexpected";
      } catch (error) {
        return (error as Error).message;
      }
    },
  });
  expect(await runHandler(workflow, {}, { id: "i", params: {} }, async () => '{"done":false}')).toEqual({
    output: "declined",
  });
});
