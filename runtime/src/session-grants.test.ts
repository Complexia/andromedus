import { expect, test } from "bun:test";
import { base64UrlEncodeBytes } from "./auth";
import { defaultRuntimeContext } from "./hub-core";
import { grantSessionKey, sessionAdmitted, sessionSocketStamp, verifySessionKeys } from "./session-grants";

const path = "race:save";
const now = 2_000_000;

async function fixture() {
  const ctx = { ...defaultRuntimeContext(), signingSecret: crypto.randomUUID(), managedSigningSecret: crypto.randomUUID() };
  const key = async () => {
    const pair = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, false, ["sign", "verify"]) as CryptoKeyPair;
    const raw = await crypto.subtle.exportKey("raw", pair.publicKey);
    if (!(raw instanceof ArrayBuffer)) throw Error("Expected a raw public key");
    return base64UrlEncodeBytes(new Uint8Array(raw));
  };
  const a = await grantSessionKey(ctx, path, { id: "alice", claims: { exp: 2100 } }, await key(), now);
  const b = await grantSessionKey(ctx, path, { id: "bob" }, await key(), now);
  return { ctx, a, b };
}

test("device grants bind both players, policy, keys, handler, project, hub and admission expiry", async () => {
  const { ctx, a, b } = await fixture();
  const stamp = await sessionSocketStamp(ctx);
  expect(await sessionAdmitted(ctx, stamp)).toBe(true);
  expect(await sessionAdmitted(ctx, { ...ctx })).toBe(true);
  expect(await sessionAdmitted(ctx, null)).toBe(false);
  expect(a.expiresAt).toBe(2_100_000);
  expect(b.expiresAt).toBe(now + 900_000);
  const keys = await verifySessionKeys(ctx, path, [a, b], now);
  expect(keys.deadlines).toEqual([a.expiresAt]);
  expect(keys.frame.valid).toEqual([true, true]);
  expect(JSON.stringify(keys.frame)).not.toContain(ctx.signingSecret);
  expect(keys.current({ ...ctx })).toBe(true);
  for (const other of [{ ...ctx, projectId: "other" }, { ...ctx, hub: "other" },
    { ...ctx, signingSecret: crypto.randomUUID() }, { ...ctx, protectedApp: true },
    { ...ctx, authConfig: { ...ctx.authConfig, allowAnonymous: false } },
    { ...ctx, authConfig: { ...ctx.authConfig, managed: { guest: true, email: false, google: false } } }]) {
    expect(await sessionAdmitted(other, stamp)).toBe(false);
    expect(await sessionAdmitted(other, ctx)).toBe(false);
    expect(keys.current(other)).toBe(false);
    expect((await verifySessionKeys(other, path, [a, b], now)).deadlines).toEqual([0]);
  }
  expect((await verifySessionKeys(ctx, "race:other", [a, b], now)).deadlines).toEqual([0]);
  expect((await verifySessionKeys(ctx, path, [a, b], a.expiresAt)).deadlines).toEqual([0]);
  await expect(grantSessionKey(ctx, path, { id: "a", claims: { exp: now / 1000 } }, a.publicKey, now)).rejects.toThrow();
  for (const fake of [null, { ...a, actor: "charlie" }, { ...a, publicKey: b.publicKey },
    { ...a, proof: b.proof }, { ...a, expiresAt: a.expiresAt + 1 }]) {
    const mixed = await verifySessionKeys(ctx, path, [fake, b, a, b], now);
    expect(mixed.frame.valid).toEqual([false, true, true, true]);
    expect(mixed.deadlines).toEqual([0, a.expiresAt]);
  }
});

test("a single player or key cannot fill both seats, and verification work is bounded", async () => {
  const { ctx, a, b } = await fixture();
  const sameKey = await grantSessionKey(ctx, path, { id: b.actor }, a.publicKey, now);
  const samePlayer = await grantSessionKey(ctx, path, { id: a.actor }, b.publicKey, now);
  expect((await verifySessionKeys(ctx, path, [a, sameKey, a, samePlayer], now)).deadlines).toEqual([0, 0]);
  const full = Array.from({ length: 64 }, () => [a, b]).flat();
  expect((await verifySessionKeys(ctx, path, full, now)).deadlines).toEqual(Array(64).fill(a.expiresAt));
  for (const bad of [null, [], [a], [...full, a, b]]) await expect(verifySessionKeys(ctx, path, bad, now)).rejects.toThrow();
});

test("managed keys are separate from customer keys and fail closed on rotation", async () => {
  const { ctx, a, b } = await fixture();
  const actor = "amu_" + "b".repeat(40);
  const managed = await grantSessionKey(ctx, path, { id: actor }, a.publicKey, now);
  expect((await verifySessionKeys(ctx, path, [managed, b], now)).frame.valid).toEqual([true, true]);
  const rotated = { ...ctx, managedSigningSecret: crypto.randomUUID() };
  expect(await sessionAdmitted(rotated, await sessionSocketStamp(ctx))).toBe(false);
  expect(await sessionAdmitted(rotated, ctx)).toBe(false);
  expect((await verifySessionKeys(rotated, path, [managed, b], now)).frame.valid).toEqual([false, true]);
  await expect(grantSessionKey({ ...ctx, managedSigningSecret: undefined }, path, { id: actor }, a.publicKey, now)).rejects.toThrow();
  await expect(grantSessionKey({ ...ctx, protectedApp: true }, path, { id: a.actor }, a.publicKey, now)).rejects.toThrow();
  const jwks = { ...ctx, authConfig: { ...ctx.authConfig, mode: "jwks" as const } };
  const external = await grantSessionKey(jwks, path, { id: a.actor }, a.publicKey, now);
  expect((await verifySessionKeys({ ...jwks, managedSigningSecret: crypto.randomUUID() },
    path, [external, b], now)).frame.valid[0]).toBe(false);
  await expect(grantSessionKey({ ...jwks, managedSigningSecret: undefined }, path, { id: a.actor }, a.publicKey, now)).rejects.toThrow();
});
