import { expect, test } from "bun:test";
import { RegisteredPolicy, validRoute } from "./registered-policy";
import { resolveProjectLimits } from "./limits";
import type { LiveProjectConfig } from "./types";

const config: LiveProjectConfig = {
  registeredRoute: true, configVersion: 1, status: "active", slug:"sample", id:"p1",
  account: { mode:"enforce", owner:"owner", tier:"free", revision:2, periodEnd:50_000 },
  limits: resolveProjectLimits("free", { maxShards:4 }), tier:"free", routeUntil:40_000,
  authConfig: { mode:"mixed", allowAnonymous:true }, signingSecret:"fixture",
  shardConfig: { strategy:"manual", shardCount:4 }, allowedOrigins:["*"], apiKeys:[],
  deployKeys:[{ role:"deploy", keyHash:"fixture", id:"d", expiresAt:new Date(5000).toISOString() }],
};

function fixture() {
  let now = 0, stored: LiveProjectConfig | undefined;
  const open = () => new RegisteredPolicy({
    read: () => stored, write: p => { stored = p ?? undefined; },
  }, () => now);
  return { open, advance: (ms: number) => { now += ms; } };
}

test("a single global policy survives restart, excludes grants and respects expiry", async () => {
  const { open, advance } = fixture();
  const route = open();
  let calls = 0;
  const load = async () => { calls++; return config; };
  await Promise.all([route.resolve(config.id, config.slug, load), route.resolve(config.id, config.slug, load)]);
  expect(calls).toBe(1);
  expect(open().current(config.slug)?.account).toEqual(config.account);
  expect(open().current(config.slug)?.deployKeys).toBeUndefined();
  expect(open().current("replacement")).toBeNull();
  expect(await route.resolve("other", config.slug, load)).toBeNull();
  advance(40_000);
  expect(open().current(config.slug)).toBeNull();
  expect(validRoute({...config,routeUntil:60_000},50_000)).toBe(false);
});

test("retirement prevents a blocked read from overwriting newer credentials", async () => {
  const {open} = fixture();
  const hub = open();
  let complete!: (v:LiveProjectConfig) => void;
  const pending = hub.resolve(config.id, config.slug, () => new Promise(r => { complete=r; }));
  hub.retire();
  await hub.resolve(config.id, config.slug, async () => ({...config, signingSecret:"rotated"}));
  complete(config);
  expect(await pending).toBeNull();
  expect(open().current(config.slug)?.signingSecret).toBe("rotated");
  hub.retire();
  expect(open().current(config.slug)).toBeNull();
});

test("reject unsafe, expired and unrelated policies", async () => {
  for (const patch of [
    {account:undefined}, {account:{...config.account!, mode:"shadow" as const}}, {status:"suspended" as const},
    {expiresAt:new Date(500).toISOString()}, {isAnonymous:true}, {unmetered:true}, {protectedApp:true},
    {authConfig:{...config.authConfig,jwksUrl:"https://example.test/keys"}}, {id:"other"}, {slug:"other"},
    {routeUntil:0}, {routeUntil:1e10}, {registeredRoute:false}, {configVersion:undefined},
  ]) {
    const hub = fixture().open();
    expect(await hub.resolve(config.id,config.slug,async () => ({...config,...patch}))).toBeNull();
  }
});
