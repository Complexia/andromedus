import { createClientToken } from "./server.js";

export type TestIdentity = {
  organizationId?: string;
  roles?: string[];
  isAnonymous?: boolean;
  name?: string;
  email?: string;
  claims?: Record<string, unknown>;
};

export function identityToken(secret: string, id: string, options: TestIdentity = {}) {
  const { organizationId, isAnonymous = false, claims, ...profile } = options;
  return createClientToken({
    secret,
    user: { ...profile, id },
    claims: { ...claims, ...(organizationId ? { organizationId } : {}), isAnonymous },
    expiresInSeconds: 3600,
  });
}

// Only local test identities. No arbitrary subject, role or claims from the browser.
export async function fixtureToken(secret: string, name: string): Promise<string | null> {
  switch (name) {
    case "anonymous": return null;
    case "guest": return identityToken(secret, name, { isAnonymous: true });
    case "alice":
    case "alex": return identityToken(secret, name, { organizationId: "alpha" });
    case "bob": return identityToken(secret, name, { organizationId: "beta" });
    case "admin": return identityToken(secret, name, { organizationId: "alpha", roles: ["admin"] });
    default: throw new Error("Unknown local identity.");
  }
}
