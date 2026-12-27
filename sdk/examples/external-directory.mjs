// Node 18+ or Bun. Mount at POST /users on your connector base URL.
// Use a distinct high-entropy server secret and one project-scoped provider client.
import { timingSafeEqual } from "node:crypto";

const iso = value => value == null ? undefined : new Date(value).toISOString();
const name = row => [row.firstName, row.lastName].filter(Boolean).join(" ") || undefined;

// Project only the listed fields. Adjust for your provider SDK's field names.
// In particular never pass through profile objects or arbitrary metadata.
export const directoryProfiles = {
  clerk(row) {
    const primary = row.emailAddresses?.find(e => e.id === row.primaryEmailAddressId);
    return { id: row.id, name: name(row), email: primary?.emailAddress, provider: "Clerk",
      emailVerified: primary ? primary.verification?.status === "verified" : undefined,
      disabled: row.banned, createdAt: iso(row.createdAt), lastSeenAt: iso(row.lastActiveAt) };
  },
  workos(row) {
    return { id: row.id, name: name(row), email: row.email ?? undefined, provider: "WorkOS",
      emailVerified: row.emailVerified, createdAt: iso(row.createdAt), lastSeenAt: iso(row.lastSignInAt) };
  },
  auth0(row) {
    return { id: row.user_id, name: row.name ?? undefined, email: row.email ?? undefined, provider: "Auth0",
      emailVerified: row.email_verified, disabled: row.blocked,
      createdAt: iso(row.created_at), lastSeenAt: iso(row.last_login) };
  },
  supabase(row) {
    return { id: row.id, email: row.email ?? undefined, provider: "Supabase",
      emailVerified: row.email ? !!row.email_confirmed_at : undefined, createdAt: iso(row.created_at),
      lastSeenAt: iso(row.last_sign_in_at) };
  },
};

// list({ query, cursor, limit }) reads one authorized page with the provider's
// server SDK. Validate cursors and use its structured search parameters.
export function directoryHandler({ secret, list, profile }) {
  if (!/^[!-~]{32,256}$/.test(secret ?? "")) throw Error("Configure a directory secret");
  const expected = Buffer.from("Bearer " + secret);
  const reply = (status, data = {}) => Response.json(data, { status, headers: { "cache-control": "private, no-store" } });
  return async request => {
    const token = Buffer.from(request.headers.get("authorization") ?? "");
    if (request.method !== "POST" || request.headers.has("cookie") || request.headers.has("origin") ||
        expected.length !== token.length || !timingSafeEqual(expected, token)) return reply(403);
    if (request.headers.get("content-type")?.split(";")[0] !== "application/json") return reply(415);
    const input = await request.json().catch(() => null);
    if (!input || typeof input !== "object" || Array.isArray(input) ||
      Object.keys(input).some(k => k !== "query" && k !== "cursor")) return reply(400);
    const { query = "", cursor = null } = input;
    if (typeof query !== "string" || query.length > 120 ||
        (cursor !== null && (typeof cursor !== "string" || !cursor || cursor.length > 512))) return reply(400);
    try {
      const { rows, nextCursor = null } = await list({ query: query.trim(), cursor, limit: 25 });
      if (!Array.isArray(rows) || rows.length > 25 ||
          (nextCursor !== null && (typeof nextCursor !== "string" || !nextCursor || nextCursor.length > 512)))
        return reply(502);
      return reply(200, { users: rows.map(profile), nextCursor });
    } catch { return reply(502); }
  };
}
