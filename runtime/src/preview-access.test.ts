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

test("regional misses share one fresh check with concurrent and subsequent reads", async () => {
  const b = burst();
  await b.read();
  b.at(PREVIEW_CHECK_MS);
  let loads = 0;
  const load = async () => { loads++; return project; };
  expect(await b.gate.resolveRoute("another", load)).toBeNull();
  expect(loads).toBe(0);
  const routes = Array.from({ length: 8 }, () => b.gate.resolveRoute(project.slug, load));
  const reader = b.gate.verify(project, load);
  b.at(PREVIEW_CHECK_MS + 360);
  await reader;
  for (const route of routes) expect(await route).toEqual({ project, refreshed: true });
  expect(b.timers).toHaveLength(0);
  b.at(2 * PREVIEW_CHECK_MS - 1);
  expect(await b.gate.resolveRoute(project.slug, load)).toEqual({ project, refreshed: false });
  expect(loads).toBe(1);
  b.at(2 * PREVIEW_CHECK_MS);
  expect(b.gate.confirmed(project.slug)).toBeNull();
  await b.gate.verify(project, load);
  expect(loads).toBe(2);
});

test("regional revalidation fails closed on revocation, replacement, expiry and disconnect", async () => {
  for (const replacement of [null, { ...project, id: "new" }, { ...project, apiKeys: [] },
    { ...project, isAnonymous: false }, { ...project, signingSecret: "new" }]) {
    const b = burst();
    await b.read();
    b.at(PREVIEW_CHECK_MS);
    await expect(b.gate.resolveRoute(project.slug, async () => replacement)).rejects.toMatchObject({ status: 403 });
    expect(b.gate.confirmed(project.slug)).toBeNull();
  }
  const b = burst();
  await b.read();
  b.at(PREVIEW_CHECK_MS);
  await expect(b.gate.resolveRoute(project.slug, async () => { throw Error("offline"); }))
    .rejects.toMatchObject({ status: 503 });
  expect(b.gate.confirmed(project.slug)).toBeNull();
  const pending = b.gate.resolveRoute(project.slug, async () => project);
  b.gate.invalidate();
  await expect(pending).rejects.toMatchObject({ status: 403 });
  expect(await b.gate.resolveRoute(project.slug, async () => project)).toBeNull();
  await b.read();
  b.at(60000);
  expect(await b.gate.resolveRoute(project.slug, async () => project)).toBeNull();
});

async function activeBurst() {
  const b = burst();
  await b.read();
  b.at(100);
  await b.read();
  b.at(2350);
  b.timers[0]!.run();
  await Promise.all(b.tasks);
  b.at(3500);
  await b.read();
  b.at(5750);
  b.timers[1]!.run();
  await Promise.all(b.tasks);
  return b;
}

test("an established session covers a change in pause length then stops refreshing", async () => {
  const b = await activeBurst();
  expect(b.timers).toHaveLength(3);
  const last = b.timers[2]!;
  expect(last.at).toBe(8000);
  b.at(last.at);
  last.run();
  await Promise.all(b.tasks);
  b.at(3500 + 6100);
  expect(b.gate.confirmed(project.slug)).toEqual(project);
  b.at(last.at + PREVIEW_CHECK_MS);
  expect(b.gate.confirmed(project.slug)).toBeNull();
  expect(b.timers).toHaveLength(3);
  expect(b.counts().loads).toBe(4);
});

test("new demand or revocation cancels the final speculative check", async () => {
  for (const revoked of [false, true]) {
    const b = await activeBurst();
    b.at(6900);
    if (revoked) b.gate.invalidate();
    else await b.read();
    expect(b.counts().cancelled).toBe(1);
    b.at(8000);
    b.timers[2]!.run();
    expect(b.counts().loads).toBe(3);
    if (revoked) expect(b.gate.confirmed(project.slug)).toBeNull();
    else expect(b.timers[3]!.at).toBe(9150);
  }
});

function durablePreview() {
  let record: string | false | undefined;
  let now = 0;
  const preview = { ...project, localPreview: true, expiresAt: new Date(86_400_000).toISOString() };
  const restart = () => new PreviewAccess(() => now, undefined, () => {
    throw new Error("A local policy must not schedule refreshes");
  }, {
    read: () => record,
    write: value => { record = value; },
  });
  return { preview, restart, advance: (ms: number) => { now += ms; } };
}

test("a verified policy survives hours idle and hub restart without authorizing a different snapshot", async () => {
  const { preview, restart, advance } = durablePreview();
  const first = restart();
  const offline = async () => { throw new Error("offline"); };
  await expect(first.verify(preview, offline)).rejects.toThrow("Cannot verify");
  expect(await restart().resolveRoute(project.slug, offline)).toBeNull();
  await first.verify(preview, async () => preview);
  advance(12 * 3_600_000);
  const resumed = restart();
  expect((await resumed.resolveRoute(project.slug, offline))?.project).toEqual(preview);
  expect(await resumed.resolveRoute("wrong", offline)).toBeNull();
  await resumed.verify(preview, offline);
  await expect(resumed.verify(preview, offline, true)).rejects.toThrow("Cannot verify");
  for (const patch of [
    { signingSecret: "rotated" }, { allowedOrigins: ["*"] }, { apiKeys: [] },
    { configVersion: 101 }, { id: "replacement" }, { expiresAt: new Date(86_400_001).toISOString() },
  ]) {
    await expect(resumed.verify({ ...preview, ...patch }, offline)).rejects.toThrow("access changed");
  }
  advance(12 * 3_600_000);
  await expect(resumed.verify(preview, offline)).rejects.toThrow("Inactive");
  expect(await restart().resolveRoute(project.slug, offline)).toBeNull();
});

test("retirement wins against bootstrap, a late control response and restart", async () => {
  const { preview, restart } = durablePreview();
  const hub = restart();
  let complete!: (p: LiveProjectConfig) => void;
  const request = hub.verify(preview, () => new Promise(resolve => { complete = resolve; }));
  hub.retire();
  complete(preview);
  await expect(request).rejects.toThrow("access changed");
  // A rolled-back transition can serve fresh requests but cannot install authority.
  const resumed = restart();
  await resumed.verify(preview, async () => preview);
  await expect(resumed.verify(preview, async () => null)).rejects.toThrow("access changed");
  expect(await restart().resolveRoute(project.slug, async () => preview)).toBeNull();
});

test("disconnect, claim, suspension and rotation invalidate access across restarts", async () => {
  for (const patch of [{ isAnonymous: false }, { status: "suspended" as const }, { signingSecret: "new" }]) {
    const { preview, restart } = durablePreview();
    const hub = restart();
    const epoch = await hub.verify(preview, async () => preview);
    hub.disconnect();
    expect(() => hub.assertCurrent(epoch)).toThrow("access changed");
    const resumed = restart();
    await expect(resumed.verify(preview, async () => ({ ...preview, ...patch }))).rejects.toThrow("access changed");
  }
});
