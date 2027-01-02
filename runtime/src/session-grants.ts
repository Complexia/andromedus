import { base64UrlEncodeBytes, computeHmacSha256, sha256Hex, timingSafeEqualStrings } from "./auth";
import type { LiveHubRuntimeContext, LiveUser } from "./types";

const lifetime = 15 * 60_000;
const utf8 = new TextEncoder();
type Grant = { actor: string; publicKey: string; expiresAt: number; proof: string };

// Bind grants to the authentication policy that admitted the player. Managed
// identities must never be vouched for by a customer-issued project key.
function policy(ctx: LiveHubRuntimeContext) {
  return JSON.stringify([ctx.projectId, ctx.hub, !!ctx.protectedApp, !!ctx.isAnonymous, ctx.authConfig]);
}

// A socket can hibernate across policy refreshes. Bind its authenticated
// identity once, without copying credentials into the socket attachment.
// Old sockets without a stamp must reauthenticate to use signed settlement.
export function sessionSocketStamp(ctx: LiveHubRuntimeContext) {
  return sha256Hex(JSON.stringify(["andromedus/direct/socket/v1", policy(ctx),
    ctx.signingSecret, ctx.managedSigningSecret]));
}

export function sessionPolicyGuard(ctx: LiveHubRuntimeContext, authority = policy(ctx)) {
  const { signingSecret, managedSigningSecret } = ctx;
  return (next: LiveHubRuntimeContext) => signingSecret === next.signingSecret &&
    managedSigningSecret === next.managedSigningSecret && authority === policy(next);
}

// HTTP supplies the context used by the router. A socket supplies the
// original stamp, even when the hub has since fetched newer settings.
export type SessionAdmission = LiveHubRuntimeContext | string | null;
export async function sessionAdmitted(ctx: LiveHubRuntimeContext, admission: SessionAdmission) {
  if (typeof admission === "string") return admission === await sessionSocketStamp(ctx);
  return !!admission && (admission === ctx || sessionPolicyGuard(admission)(ctx));
}

function signingKey(ctx: LiveHubRuntimeContext, actor: string) {
  if (/^amu_[a-f0-9]{40}$/.test(actor)) return ctx.managedSigningSecret;
  if (ctx.protectedApp) return;
  // A JWKS-only policy explicitly excludes the customer HS256 key.
  return ctx.authConfig.mode === "jwks" ? ctx.managedSigningSecret : ctx.signingSecret;
}

// Use a domain-specific message, separate from JWTs and storage URLs. A
// proof alone cannot sign an approval and never authenticates an API call.
async function proof(secret: string, scope: string, path: string, grant: Omit<Grant, "proof">) {
  const message = JSON.stringify(["andromedus/direct/key/v1", scope, path,
    grant.actor, grant.publicKey, grant.expiresAt]);
  return base64UrlEncodeBytes(await computeHmacSha256(secret, utf8.encode(message)));
}

function validKey(key: unknown): key is string {
  return typeof key === "string" && /^[A-Za-z0-9_-]{87}$/.test(key);
}

export async function grantSessionKey(
  ctx: LiveHubRuntimeContext, path: unknown, user: LiveUser, publicKey: unknown, now: number,
): Promise<Grant> {
  const actor = user.id;
  const secret = signingKey(ctx, actor);
  const exp = user.claims?.exp;
  const expiresAt = Math.min(now + lifetime, typeof exp === "number" ? Math.floor(exp * 1000) : Infinity);
  if (!actor || actor.length > 256 || !secret || !validKey(publicKey) || !Number.isSafeInteger(expiresAt) ||
      expiresAt <= now || typeof path !== "string" || !path || path.length > 256) throw Error("Invalid session key");
  const grant = { actor, publicKey, expiresAt };
  return { ...grant, proof: await proof(secret, await sha256Hex(policy(ctx)), path, grant) };
}

// Bound this capability independently of guest-side validation. Return only
// booleans to the game. Retain the original key deadlines for the commit.
export async function verifySessionKeys(ctx: LiveHubRuntimeContext, path: string, input: unknown, now: number) {
  if (!Array.isArray(input) || !input.length || input.length > 128 || input.length % 2)
    throw Error("Invalid session grants");
  const authority = policy(ctx);
  const current = sessionPolicyGuard(ctx, authority);
  const scope = await sha256Hex(authority);
  const valid = await Promise.all(input.map(async (g: Grant | null) => {
    if (!g || typeof g.actor !== "string" || !g.actor || g.actor.length > 256 ||
        !validKey(g.publicKey) || !Number.isSafeInteger(g.expiresAt) ||
        g.expiresAt <= now || g.expiresAt > now + lifetime ||
        typeof g.proof !== "string" || !/^[A-Za-z0-9_-]{43}$/.test(g.proof)) return false;
    const secret = signingKey(ctx, g.actor);
    return !!secret && timingSafeEqualStrings(g.proof, await proof(secret, scope, path, g));
  }));
  const deadlines: number[] = [];
  for (let i = 0; i < valid.length; i += 2) {
    deadlines.push(valid[i] && valid[i + 1] && input[i].actor !== input[i + 1].actor &&
      input[i].publicKey !== input[i + 1].publicKey ? Math.min(input[i].expiresAt, input[i + 1].expiresAt) : 0);
  }
  return {
    frame: { projectId: ctx.projectId, hub: ctx.hub, path, now, valid },
    deadlines,
    current,
  };
}
