import { expect, test } from "bun:test";
import { resolveProjectLimits } from "./limits";
import { localPreview, PreviewAccess } from "./preview-access";
import type { LiveProjectConfig } from "./types";

const project: LiveProjectConfig = {
  id: "preview-id",
  slug: "preview",
  status: "active",
  isAnonymous: true,
  localPreview: true,
  configVersion: 100,
  expiresAt: new Date(86_400_000).toISOString(),
  limits: resolveProjectLimits("free", { maxShards: 1 }),
  tier: "free",
  allowedOrigins: ["https://example.com"],
  authConfig: { mode: "mixed", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
  signingSecret: "fixture",
  shardConfig: { strategy: "manual", shardCount: 1 },
  apiKeys: [{ id: "1", role: "server", keyHash: "fixture" }],
};

test("only eligible versioned, active single-hub local previews qualify", () => {
  expect(localPreview(project)).toBe(true);
  for (const patch of [
    { localPreview: false },
    { isAnonymous: false },
    { protectedApp: true },
    { unmetered: true },
    { status: "suspended" as const },
    { configVersion: undefined },
    { expiresAt: null },
    { limits: { ...project.limits, maxShards: 2 } },
    { authConfig: { ...project.authConfig, jwksUrl: "https://example.com/jwks.json" } },
  ]) expect(localPreview({ ...project, ...patch })).toBe(false);
});

function durablePreview() {
  let record: string | false | undefined;
  let now = 0;
  const restart = () => new PreviewAccess(() => now, {
    read: () => record,
    write: value => { record = value; },
  });
  return { preview: project, restart, advance: (ms: number) => { now += ms; } };
}

test("concurrent initial lookups coalesce and a verified policy survives hours idle and hub restart", async () => {
  const { preview, restart, advance } = durablePreview();
  const first = restart();
  const offline = async () => { throw new Error("offline"); };
  await expect(first.verify(preview, offline)).rejects.toThrow("Cannot verify");
  expect(restart().resolveRoute(preview.slug)).toBeNull();

  let loads = 0;
  const load = async () => { loads++; return { ...preview }; };
  await Promise.all(Array.from({ length: 8 }, () => first.verify(preview, load)));
  expect(loads).toBe(1);

  advance(12 * 3_600_000);
  const resumed = restart();
  expect(resumed.resolveRoute(preview.slug)).toEqual(preview);
  expect(resumed.resolveRoute("wrong")).toBeNull();

  const trace: { source: "local" | "lookup" | "coalesced" } = { source: "lookup" };
  await resumed.verify(preview, offline, false, trace);
  expect(trace.source).toBe("local");

  // Administrative reads always check independently.
  await expect(resumed.verify(preview, offline, true)).rejects.toThrow("Cannot verify");
  await resumed.verify(preview, load, true);
  expect(loads).toBe(2);

  for (const patch of [
    { signingSecret: "rotated" }, { allowedOrigins: ["*"] }, { apiKeys: [] },
    { configVersion: 101 }, { id: "replacement" }, { expiresAt: new Date(86_400_001).toISOString() },
  ]) {
    await expect(resumed.verify({ ...preview, ...patch }, offline)).rejects.toThrow("access changed");
  }

  advance(12 * 3_600_000);
  await expect(resumed.verify(preview, offline)).rejects.toThrow("Inactive");
  expect(restart().resolveRoute(preview.slug)).toBeNull();
});

test("expiry while the hub is verifying access rejects the request", async () => {
  let now = 86_399_999;
  const gate = new PreviewAccess(() => now);
  await expect(gate.verify(project, async () => {
    now++;
    return project;
  })).rejects.toMatchObject({ status: 403 });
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
  expect(restart().resolveRoute(preview.slug)).toBeNull();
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
