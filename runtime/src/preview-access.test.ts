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
