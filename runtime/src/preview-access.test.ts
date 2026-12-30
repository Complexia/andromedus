import { expect, test } from "bun:test";
import { resolveProjectLimits } from "./limits";
import { PreviewAccess, PREVIEW_CHECK_MS, singleHubPreview } from "./preview-access";
import type { LiveProjectConfig } from "./types";

const project: LiveProjectConfig = {
  id: "preview-id",
  slug: "preview",
  status: "active",
  isAnonymous: true,
  configVersion: 100,
  expiresAt: new Date(60_000).toISOString(),
  limits: resolveProjectLimits("free", { maxShards: 1 }),
  tier: "free",
  allowedOrigins: ["https://example.com"],
  authConfig: { mode: "mixed", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
  signingSecret: "fixture",
  shardConfig: { strategy: "manual", shardCount: 1 },
  apiKeys: [{ id: "1", role: "server", keyHash: "fixture" }],
};

test("only versioned, active single-hub previews qualify", () => {
  expect(singleHubPreview(project)).toBe(true);
  for (const patch of [
    { isAnonymous: false }, { protectedApp: true }, { status: "suspended" as const },
    { configVersion: undefined }, { expiresAt: null }, { limits: { ...project.limits, maxShards: 2 } },
  ]) expect(singleHubPreview({ ...project, ...patch })).toBe(false);
});

test("concurrent callers share a fixed window measured from the first lookup, with no stale fallback", async () => {
  let time = 0, count = 0;
  const gate = new PreviewAccess(() => time);
  const load = async () => { count++; return { ...project }; };
  const first = gate.verify(project, load);
  time = PREVIEW_CHECK_MS - 1;
  await Promise.all([first, ...Array.from({ length: 12 }, () => gate.verify(project, load))]);
  await gate.verify(project, load);
  expect(count).toBe(1);
  // Server-side budget changes always check independently.
  await gate.verify(project, load, true);
  expect(count).toBe(2);
  time++;
  await expect(gate.verify(project, async () => { throw Error("offline"); })).rejects.toMatchObject({ status: 503 });
  await gate.verify(project, load);
  expect(count).toBe(3);
  time = 60_000;
  await expect(gate.verify(project, load)).rejects.toMatchObject({ status: 403 });
});

test("disconnect and purge invalidate outstanding requests and late control responses", async () => {
  const gate = new PreviewAccess(() => 100);
  const prior = await gate.verify(project, async () => project);
  const pending = gate.verify(project, async () => project, true);
  gate.invalidate();
  expect(() => gate.assertCurrent(prior)).toThrow("access changed");
  await expect(pending).rejects.toMatchObject({ status: 403 });
  await expect(gate.verify(project, async () => null)).rejects.toMatchObject({ status: 403 });
  await expect(gate.verify(project, async () => ({ ...project, isAnonymous: false }))).rejects.toMatchObject({ status: 403 });
});

test("same-slug authority changes cannot borrow an earlier check", async () => {
  for (const patch of [
    { apiKeys: [] }, { signingSecret: "rotated" }, { configVersion: 101 }, { allowedOrigins: [] },
    { id: "replacement" }, { managedSigningSecret: "changed" },
  ]) {
    const gate = new PreviewAccess(() => 100);
    await gate.verify(project, async () => project);
    await expect(gate.verify({ ...project, ...patch }, async () => project)).rejects.toMatchObject({ status: 403 });
    await expect(gate.verify(project, async () => ({ ...project, ...patch }))).rejects.toMatchObject({ status: 403 });
  }
});

test("expiry while the hub is verifying access rejects the request", async () => {
  let now = 59_999;
  const gate = new PreviewAccess(() => now);
  await expect(gate.verify(project, async () => {
    now++;
    return project;
  })).rejects.toMatchObject({ status: 403 });
});

test("only active previews refresh early, without extending stale authority across the deadline", async () => {
  let now = 0;
  let refresh: Promise<void> | undefined;
  const gate = new PreviewAccess(() => now, task => { refresh = task; });
  let loads = 0;
  let finish!: (value: LiveProjectConfig | null) => void;
  const slow = () => {
    loads++;
    return new Promise<LiveProjectConfig | null>(resolve => { finish = resolve; });
  };
  await gate.verify(project, async () => project);
  now = PREVIEW_CHECK_MS - 500;
  const prior = await gate.verify(project, slow);
  await gate.verify(project, slow);
  expect(refresh).toBeDefined();
  now += 500;
  const waiting = gate.verify(project, slow);
  expect(loads).toBe(1);
  finish(null);
  await refresh;
  await expect(waiting).rejects.toMatchObject({ status: 403 });
  expect(() => gate.assertCurrent(prior)).toThrow("access changed");
});

test("early refresh does not repopulate the cache after disconnect", async () => {
  let now = 0;
  let finish!: (project: LiveProjectConfig) => void;
  let task!: Promise<void>;
  const gate = new PreviewAccess(() => now, work => { task = work; });
  await gate.verify(project, async () => project);
  now += PREVIEW_CHECK_MS - 1;
  await gate.verify(project, () => new Promise(resolve => { finish = resolve; }));
  gate.invalidate();
  finish(project);
  await task;
  await expect(gate.verify(project, async () => null)).rejects.toMatchObject({ status: 403 });
});

test("a slow control response cannot create an already expired check", async () => {
  let now = 0;
  const gate = new PreviewAccess(() => now);
  await expect(gate.verify(project, async () => {
    now += PREVIEW_CHECK_MS;
    return project;
  })).rejects.toMatchObject({ status: 503 });
});

function burst() {
  let time = 0, loads = 0, cancelled = 0;
  const tasks: Promise<void>[] = [];
  const timers: { run: () => void; at: number }[] = [];
  const gate = new PreviewAccess(() => time, task => tasks.push(task), (run, delay) => {
    timers.push({ run, at: time + delay });
    return () => { cancelled++; };
  });
  return {
    gate, timers, tasks, counts: () => ({ loads, cancelled }),
    at: (now: number) => { time = now; },
    read: () => gate.verify(project, async () => { loads++; return project; }),
  };
}

test("a burst schedules one advance check and stops when traffic stops", async () => {
  const b = burst();
  await b.read();
  expect(b.timers).toHaveLength(0);
  b.at(100);
  for (let i = 0; i < 10; i++) await b.read();
  expect(b.timers).toHaveLength(1);
  const timer = b.timers[0]!;
  expect(timer.at).toBe(2350);
  b.at(timer.at);
  timer.run();
  await Promise.all(b.tasks);
  expect(b.timers).toHaveLength(1);
  expect(b.counts().loads).toBe(2);
  b.at(3500);
  await b.read();
  expect(b.counts().loads).toBe(2);
  // Missed timer: the prior refresh's absolute deadline still applies.
  b.at(timer.at + PREVIEW_CHECK_MS);
  await b.read();
  b.timers[1]!.run();
  expect(b.counts()).toEqual({ loads: 3, cancelled: 1 });
});

test("disconnect cancels a queued timer even if its callback was already dispatched", async () => {
  const b = burst();
  await b.read();
  await b.read();
  b.gate.invalidate();
  b.at(2250);
  b.timers[0]!.run();
  expect(b.counts()).toEqual({ loads: 1, cancelled: 1 });
  await expect(b.gate.verify(project, async () => null)).rejects.toMatchObject({ status: 403 });
});

test("a failed advance check cannot extend the deadline or trigger polling", async () => {
  const b = burst();
  await b.read();
  const offline = async () => { throw Error("offline"); };
  await b.gate.verify(project, offline);
  b.at(2250);
  b.timers[0]!.run();
  await Promise.all(b.tasks);
  b.at(PREVIEW_CHECK_MS);
  await expect(b.gate.verify(project, offline)).rejects.toMatchObject({ status: 503 });
  expect(b.timers).toHaveLength(1);
});

test("foreground recheck supersedes a delayed timer and fences an in-flight revocation", async () => {
  const b = burst();
  await b.read();
  b.at(1400);
  await b.read();
  let finish!: (current: LiveProjectConfig) => void;
  b.at(2500);
  const epoch = await b.gate.verify(project, () => new Promise(resolve => { finish = resolve; }));
  expect(b.counts().cancelled).toBe(1);
  b.gate.invalidate();
  finish(project);
  await Promise.all(b.tasks);
  b.timers[0]!.run();
  expect(() => b.gate.assertCurrent(epoch)).toThrow("access changed");
  await expect(b.gate.verify(project, async () => null)).rejects.toMatchObject({ status: 403 });
});

test("the hub only shares current, matching snapshots and never extends their deadline", async () => {
  const b = burst();
  expect(b.gate.confirmed(project.slug)).toBeNull();
  await b.read();
  b.at(2999);
  expect(b.gate.confirmed("another")).toBeNull();
  expect(b.gate.confirmed(project.slug)).toEqual(project);
  expect(b.timers).toHaveLength(0);
  b.at(3000);
  expect(b.gate.confirmed(project.slug)).toBeNull();
  await b.read();
  b.gate.invalidate();
  expect(b.gate.confirmed(project.slug)).toBeNull();
});

test("a repeated gap moves one timer without granting access through the gap", async () => {
  const b = burst();
  await b.read();
  b.at(6100);
  await b.read();
  b.at(6400);
  await b.read();
  expect(b.timers).toHaveLength(1);
  const timer = b.timers[0]!;
  expect(timer.at).toBe(10700);
  b.at(10000);
  expect(b.gate.confirmed(project.slug)).toBeNull();
  b.at(timer.at);
  timer.run();
  await Promise.all(b.tasks);
  b.at(12200);
  expect(b.gate.confirmed(project.slug)).toEqual(project);
  expect(b.timers).toHaveLength(1);
  b.at(timer.at + PREVIEW_CHECK_MS);
  expect(b.gate.confirmed(project.slug)).toBeNull();
});

test("an unexpected early return during a predicted pause must recheck access", async () => {
  const b = burst();
  await b.read();
  b.at(6500);
  await b.read();
  await b.read();
  b.at(9800);
  await expect(b.gate.verify(project, async () => null)).rejects.toMatchObject({ status: 403 });
  b.at(11500);
  b.timers[0]!.run();
  expect(b.tasks).toHaveLength(0);
  expect(b.gate.confirmed(project.slug)).toBeNull();
});
