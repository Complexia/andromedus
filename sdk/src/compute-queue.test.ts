import { expect, test } from "bun:test";
import { ComputeQueue } from "./compute-queue.js";

const queue = () => new ComputeQueue(() => Error("busy"), () => Error("interrupted"));

test("cancellation and shutdown release queued bytes without claiming a slot", async () => {
  const q = queue();
  const limit = 2 * 1024 * 1024;
  const controller = new AbortController();
  let claims = 0;
  const first = q.wait(limit - 1, controller.signal, () => claims++);
  const second = q.wait(1, undefined, () => claims++);
  expect(() => q.wait(1)).toThrow("busy");
  controller.abort();
  await expect(first).rejects.toThrow("interrupted");
  const third = q.wait(limit - 1, undefined, () => claims++);
  expect(q.grant()).toBe(true);
  expect(claims).toBe(1);
  await second;
  q.close();
  await expect(third).rejects.toThrow("interrupted");
  expect(q.grant()).toBe(false);
  expect(claims).toBe(1);
});

test("a timed out waiter frees its place and cannot receive a later grant", async () => {
  const q = queue();
  const limit = 2 * 1024 * 1024;
  await expect(q.wait(limit)).rejects.toThrow("busy");
  expect(q.grant()).toBe(false);
  const next = q.wait(limit);
  expect(q.grant()).toBe(true);
  await next;
});
