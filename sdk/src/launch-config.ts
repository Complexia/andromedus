export type Provider = "email" | "google" | "durango";
export type ManagedAuth = { providers: Provider[]; guests?: false };

export function managedProviders(auth: unknown): Provider[] {
  if (auth === "managed") return ["email"];
  if (
    auth &&
    typeof auth === "object" &&
    "providers" in auth &&
    (!("guests" in auth) || auth.guests === false) &&
    Object.keys(auth).every((k) => ["providers", "guests"].includes(k)) &&
    Array.isArray(auth.providers) &&
    auth.providers.length &&
    auth.providers.every((value) => value === "email" || value === "google" || value === "durango")
  )
    return [...new Set<Provider>(["email", ...auth.providers])];
  throw new Error('Use "managed" or { "providers": ["email"], "guests": false } for managed auth.');
}

export function hostingEnabled(config: { hosting?: unknown; deployApp?: unknown }) {
  if (config.hosting === undefined) return config.deployApp === true;
  const hosting = config.hosting;
  if (
    !hosting ||
    typeof hosting !== "object" ||
    !("enabled" in hosting) ||
    typeof hosting.enabled !== "boolean"
  )
    throw new Error("Set hosting.enabled to a boolean.");
  return hosting.enabled;
}
