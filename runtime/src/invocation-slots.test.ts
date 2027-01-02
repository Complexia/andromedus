import { expect, test } from "bun:test";
import { InvocationSlots } from "./invocation-slots";

test("burst queue transfers slots FIFO and rejects excess and nested work", async () => {
  const slots = new InvocationSlots();
  for (let i = 0; i < 16; i++) expect(slots.acquire(1, true)).toBeUndefined();
  expect(() => slots.acquire(1, false)).toThrow("Too many");
  expect(() => slots.acquire(5 * 1024 * 1024, true)).toThrow("Too many");
  const order: number[] = [];
  const pending = Array.from({ length: 112 }, (_, i) => slots.acquire(1, true)!.then(() => order.push(i)));
  expect(() => slots.acquire(1, true)).toThrow("Too many");
  for (let i = 0; i < pending.length; i++) {
    slots.release();
    await pending[i];
    expect(order.length).toBe(i + 1);
    expect(order[i]).toBe(i);
  }
  slots.release();
  expect(slots.acquire(1, true)).toBeUndefined();
});

test("queue expiry leaves active capacity intact", async () => {
  const slots = new InvocationSlots();
  for (let i = 0; i < 16; i++) slots.acquire(1, false);
  await expect(slots.acquire(4 * 1024 * 1024, true)!).rejects.toThrow("Too many");
  expect(() => slots.acquire(1, false)).toThrow("Too many");
  const next = slots.acquire(1, true);
  slots.release();
  await next;
});

test("same-room commands serialize without blocking other rooms", async () => {
  const slots = new InvocationSlots();
  expect(slots.acquire(1, true, "race")).toBeUndefined();
  const second = slots.acquire(1, true, "race")!;
  const third = slots.acquire(1, true, "race")!;
  expect(second).toBeInstanceOf(Promise);
  expect(third).toBeInstanceOf(Promise);
  for (let i = 0; i < 15; i++) expect(slots.acquire(1, true)).toBeUndefined();
  const unrelated = slots.acquire(1, true, "board")!;
  slots.release();
  await unrelated;
  slots.release("race");
  await second;
  slots.release("race");
  await third;
  slots.release("race");
  slots.release("board");
  for (let i = 0; i < 15; i++) slots.release();
  expect(slots.acquire(1, true, "race")).toBeUndefined();
});
