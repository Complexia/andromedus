import test from "node:test";
import assert from "node:assert/strict";
import { resumePlan } from "./stream-browser.mjs";
import { JoinError } from "./stream-join.mjs";

const config = {
  url: "https://example.test",
  project: "trial",
  tokens: ["private-token"],
  publishableKey: "private-key",
};

test("tab loss preserves completed rows and skips the interrupted trial", async () => {
  const start = Date.now() + 10000;
  const plan = ["finished", "interrupted", "future"].map((room, i) => ({
    room, start: start + i * 30000,
  }));
  const input = { config, plan };
  let saved;
  const save = async (state) => { saved = JSON.stringify(state); };
  const calls = [];
  const run = async (_, row) => {
    calls.push(row.room);
    if (row.room === "interrupted") throw Error("worker gone");
    return { room: row.room, final: 2 };
  };
  const resume = (input) =>
    resumePlan(input, saved && JSON.parse(saved), save, undefined, run, async () => {});
  await assert.rejects(resume(input), /worker gone/);
  assert.equal(JSON.parse(saved).running, 1);
  assert.ok(!saved.includes("private-"));
  await assert.rejects(resume({ config, plan: plan.slice(1) }), /Mismatched/);
  await assert.rejects(resume({ config: { ...config, streamPings: true }, plan }), /Mismatched/);
  const rows = await resume(input);
  assert.deepEqual(rows, [
    { room: "finished", final: 2 },
    { room: "interrupted", index: 0, start: plan[1].start, interrupted: true },
    { room: "future", final: 2 },
  ]);
  assert.deepEqual(await resume(input), rows);
  assert.deepEqual(calls, ["finished", "interrupted", "future"]);
  assert.ok(!saved.includes("private-"));
});

test("a missed start and a terminal refusal cannot be retried by reopening", async () => {
  const plan = [-1, 5000, 10000].map((delay) => ({ start: Date.now() + delay, room: "test" }));
  let saved, calls = 0;
  const resume = () => resumePlan({ config, plan }, saved, async (state) => {
    saved = structuredClone(state);
  }, undefined, async () => {
    calls++;
    throw new JoinError({ terminal: "forbidden" });
  });
  const rows = await resume();
  assert.equal(rows[0].missed, true);
  assert.equal(rows[1].joinFailure.terminal, "forbidden");
  assert.deepEqual(await resume(), rows);
  assert.equal(calls, 1);
});
