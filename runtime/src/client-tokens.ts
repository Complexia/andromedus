import { signHs256Jwt } from "./auth";
import { LiveError, type LiveProjectConfig } from "./types";

// POST /v1/projects/:slug/tokens (server or admin key).
//
// Mints a short-lived HS256 client token signed with the project's signing
// secret, so a backend hosted anywhere can grant a signed-in user exactly the
// topics it may read (`topics` / `topicPrefixes` claims, checked against
// `authConfig.scopedTopicPrefixes`) without ever handling that secret.
// Only identity and topic grants are accepted: callers cannot set issuer,
// audience or other claims, and cannot mint managed (Andromedus Auth)
// identities.

export const CLIENT_TOKEN_DEFAULT_TTL_SECONDS = 15 * 60;
export const CLIENT_TOKEN_MAX_TTL_SECONDS = 24 * 60 * 60;
export const CLIENT_TOKEN_MAX_TOPICS = 200;
export const CLIENT_TOKEN_MAX_TOPIC_PREFIXES = 20;
const MAX_TOPIC_LENGTH = 256;
const MAX_ID_LENGTH = 256;
const MANAGED_SUBJECT = /^amu_/;

export interface ClientTokenResult {
  token: string;
  expiresAt: number;
}

function optionalString(value: unknown, field: string, max: number): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== "string" || value.length > max) {
    throw new LiveError("invalid", `${field} must be a string of at most ${max} characters.`);
  }
  return value;
}

function stringList(value: unknown, field: string, maxItems: number): string[] | undefined {
  if (value === undefined || value === null) return undefined;
  if (!Array.isArray(value) || value.length > maxItems) {
    throw new LiveError("invalid", `${field} must be a list of at most ${maxItems} strings.`);
  }
  const out = new Set<string>();
  for (const entry of value) {
    if (typeof entry !== "string" || entry.length === 0 || entry.length > MAX_TOPIC_LENGTH) {
      throw new LiveError("invalid", `${field} entries must be non-empty strings of at most ${MAX_TOPIC_LENGTH} characters.`);
    }
    out.add(entry);
  }
  return [...out];
}

export async function mintClientToken(
  project: Pick<LiveProjectConfig, "authConfig" | "signingSecret">,
  body: Record<string, unknown>,
  nowMs: number,
  scopedJti?: string,
): Promise<ClientTokenResult> {
  const mode = project.authConfig.mode;
  if (mode !== "hs256" && mode !== "mixed" && mode !== "open") {
    throw new LiveError("conflict", "Client tokens need the project's auth mode to be HS256 or mixed.");
  }
  if (!project.signingSecret) {
    throw new LiveError("unavailable", "This project has no signing secret.");
  }
  const user = body.user;
  if (!user || typeof user !== "object" || Array.isArray(user)) {
    throw new LiveError("invalid", "tokens requires a user object with an id.");
  }
  const rawUser = user as Record<string, unknown>;
  const id = optionalString(rawUser.id, "user.id", MAX_ID_LENGTH);
  if (!id || !id.trim()) throw new LiveError("invalid", "tokens requires user.id.");
  if (MANAGED_SUBJECT.test(id)) {
    throw new LiveError("invalid", "user.id cannot use the reserved amu_ prefix.");
  }
  const name = optionalString(rawUser.name, "user.name", MAX_ID_LENGTH);
  const email = optionalString(rawUser.email, "user.email", MAX_ID_LENGTH);
  const topics = stringList(body.topics, "topics", CLIENT_TOKEN_MAX_TOPICS);
  const topicPrefixes = stringList(body.topicPrefixes, "topicPrefixes", CLIENT_TOKEN_MAX_TOPIC_PREFIXES);

  const ttlRaw = body.expiresInSeconds ?? CLIENT_TOKEN_DEFAULT_TTL_SECONDS;
  if (typeof ttlRaw !== "number" || !Number.isFinite(ttlRaw) || ttlRaw <= 0) {
    throw new LiveError("invalid", "expiresInSeconds must be a positive number.");
  }
  const ttl = Math.min(Math.floor(ttlRaw), CLIENT_TOKEN_MAX_TTL_SECONDS);
  if (ttl < 1) throw new LiveError("invalid", "expiresInSeconds must be at least 1.");

  const iat = Math.floor(nowMs / 1000);
  const payload: Record<string, unknown> = { sub: id, iat, exp: iat + ttl };
  if (scopedJti) {
    if (ttl > 900 || topicPrefixes) throw new LiveError("invalid", "Scoped tokens require exact topics and a lifetime of at most 900 seconds.");
    payload.andromedusScoped = true;
    payload.jti = scopedJti;
  }
  if (name !== undefined) payload.name = name;
  if (email !== undefined) payload.email = email;
  if (topics) payload.topics = topics;
  if (topicPrefixes) payload.topicPrefixes = topicPrefixes;
  // Satisfy the project's own issuer/audience checks.
  if (project.authConfig.issuer) payload.iss = project.authConfig.issuer;
  if (project.authConfig.audience) payload.aud = project.authConfig.audience;

  return { token: await signHs256Jwt(payload, project.signingSecret), expiresAt: (iat + ttl) * 1000 };
}
