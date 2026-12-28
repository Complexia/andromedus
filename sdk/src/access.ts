import { AppError, type FunctionAuthCtx } from "./functions.js";

export type AccessMode = "private" | "organization" | "admin" | "public";
type Context = { auth: FunctionAuthCtx; env?: Record<string, string | undefined> };

function denied(): never {
  throw new AppError("Access denied.", { code: "forbidden" });
}

/** Resolve a partition from the verified principal, never from query arguments.
 * A server-side APP_MEMBERSHIPS map, when set, overrides all token grants.
 * For dynamic membership use a transactional lookup in the application instead. */
export function requireAccess(ctx: Context, mode: Exclude<AccessMode, "public">) {
  const user = ctx.auth.requireUser();
  if (!user.id || user.isAnonymous || user.provider === "guest" ||
      user.claims?.isAnonymous || user.claims?.provider === "guest") denied();
  const userId = user.id;
  if (mode === "private") return { userId, scopeId: "user:" + userId };

  let organizationId = user.claims?.organizationId;
  let roles: unknown = user.roles ?? user.claims?.roles;
  const grants = ctx.env?.APP_MEMBERSHIPS;
  if (grants !== undefined) {
    let members;
    try { members = JSON.parse(grants); } catch { denied(); }
    if (!members || typeof members !== "object" || Array.isArray(members) ||
        !Object.prototype.hasOwnProperty.call(members, userId)) denied();
    organizationId = members[userId]?.organizationId;
    roles = members[userId]?.roles;
  }
  if (mode === "organization" && typeof organizationId === "string" && organizationId.trim()) {
    return { userId, scopeId: "organization:" + organizationId };
  }
  if (mode === "admin" && Array.isArray(roles) && roles.includes("admin")) {
    return { userId, scopeId: "admin" };
  }
  denied();
}

/** Check direct ID lookups before returning or modifying a row. Missing and
 * out-of-scope rows return the same error, including for deletes. */
export function requireRow<T extends { scopeId: string }>(scopeId: string, row: T | null | undefined): T {
  if (!row || row.scopeId !== scopeId) denied();
  return row;
}
