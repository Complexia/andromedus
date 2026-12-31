import { expect, test } from "bun:test";
import type { StandaloneSocketAttachment } from "./hub-core";
import type { LiveHubRuntimeContext } from "./types";
import { canResumeConfig } from "./socket-refresh";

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
