import { expect, test } from "bun:test";
import type { StandaloneSocketAttachment } from "./hub-core";
import type { LiveHubRuntimeContext } from "./types";
import { canResumeConfig, SocketRefresh } from "./socket-refresh";

const key = { projectId: "one", projectSlug: "example", hub: "shard-0" };
const context = {
  ...key, status: "active", configVersion: 10, account: { revision: 3 },
} as LiveHubRuntimeContext;
const socket: StandaloneSocketAttachment = {
  ...key, user: null, expiresAt: null, topics: [], presence: {}, connId: "c",
  configCheck: { at: 1000, version: 10, revision: 3 },
};

test("a hibernation wake can only spend the remaining part of a server check", () => {
  expect(canResumeConfig(context, socket, 999)).toBeFalse();
  expect(canResumeConfig(context, socket, 32_500)).toBeTrue();
  expect(canResumeConfig(context, socket, 60_999)).toBeTrue();
  expect(canResumeConfig(context, socket, 61_000)).toBeFalse();
  expect(canResumeConfig(context, null, 32_500)).toBeFalse();
  expect(canResumeConfig(context, { ...socket, configCheck: undefined }, 32_500)).toBeFalse();
});

test("changed project, shard, billing revision and access state require fresh checks", () => {
  for (const change of [
    { projectId: "two" }, { projectSlug: "other" }, { hub: "shard-1" },
    { configVersion: 11 }, { configVersion: undefined }, { account: undefined },
    { account: { ...context.account!, revision: 4 } }, { status: "suspended" as const },
    { protectedApp: true }, { isAnonymous: true }, { expiresAt: "2026-12-31T00:00:00Z" },
  ]) expect(canResumeConfig({ ...context, ...change }, socket, 32_500)).toBeFalse();
});

test("a burst shares one refresh, without caching failures or mixing context versions", async () => {
  const gate = new SocketRefresh<number>();
  let calls = 0;
  const lookup = async () => ++calls;
  const one = gate.get(context, lookup);
  const burst = Array.from({length: 1000}, () => gate.get(context, lookup));
  expect(calls).toBe(1);
  const next = {...context, configVersion:11};
  const two = gate.get(next, lookup);
  expect(await one).toBe(1);
  expect((await Promise.all(burst)).every(n => n === 1)).toBeTrue();
  expect(await two).toBe(2);
  const failure = gate.get(next, async () => { throw new Error("offline"); });
  expect(gate.get(next, lookup)).toBe(failure);
  await expect(failure).rejects.toThrow("offline");
  expect(await gate.get(next, lookup)).toBe(3);
});

test("active sockets warm once and a hard expiry shares the same check", async () => {
  const gate = new SocketRefresh<number>();
  let calls = 0;
  const lookup = async () => ++calls;
  expect(gate.warm(context, 57_999, lookup)).toBeUndefined();
  const warm = gate.warm(context, 58_000, lookup);
  expect(gate.warm(context, 59_000, lookup)).toBeUndefined();
  const blocking = gate.get(context, lookup);
  expect(await warm).toBe(1);
  expect(await blocking).toBe(1);
  expect(gate.warm(context, 60_000, lookup)).toBeUndefined();
  expect(calls).toBe(1);
});

test("early failure cannot spin or authorize work at the deadline", async () => {
  const gate = new SocketRefresh<number>();
  const fail = async () => { throw Error("offline"); };
  expect(await gate.warm(context, 58_000, fail)).toBeUndefined();
  expect(gate.warm(context, 59_999, fail)).toBeUndefined();
  await expect(gate.get(context, fail)).rejects.toThrow("offline");
  expect(await gate.get(context, async () => 42)).toBe(42);
});
