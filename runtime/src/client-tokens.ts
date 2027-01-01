import { signHs256Jwt } from "./auth";
import { DOC_USER_SPACE, parseDocId } from "./doc-engine";
import { LiveError, type LiveProjectConfig } from "./types";

// POST /v1/projects/:slug/tokens (server or admin key).
//
// Mints a short-lived HS256 client token signed with the project's signing
// secret, so a backend hosted anywhere can grant a signed-in user exactly the
// topics it may read (`topics` / `topicPrefixes` claims, checked against
// `authConfig.scopedTopicPrefixes`) without ever handling that secret.
// `docs`, `docsRead` and `docPrefixes` grant live documents (doc-engine.ts).
// Ordinary server tokens may include a room and namespaced app metadata.
// Callers cannot override reserved claims or mint managed identities.

export const CLIENT_TOKEN_DEFAULT_TTL_SECONDS = 15 * 60;
export const CLIENT_TOKEN_MAX_TTL_SECONDS = 24 * 60 * 60;
export const CLIENT_TOKEN_MAX_TOPICS = 200;
export const CLIENT_TOKEN_MAX_TOPIC_PREFIXES = 20;
export const CLIENT_TOKEN_MAX_DOCS = 50;
const MAX_TOPIC_LENGTH = 256;
const MAX_DOC_ID_LENGTH = 400;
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

function stringList(value: unknown, field: string, maxItems: number, maxLength = MAX_TOPIC_LENGTH): string[] | undefined {
  if (value === undefined || value === null) return undefined;
  if (!Array.isArray(value) || value.length > maxItems) {
    throw new LiveError("invalid", `${field} must be a list of at most ${maxItems} strings.`);
  }
  const out = new Set<string>();
  for (const entry of value) {
    if (typeof entry !== "string" || entry.length === 0 || entry.length > maxLength) {
      throw new LiveError("invalid", `${field} entries must be non-empty strings of at most ${maxLength} characters.`);
    }
    out.add(entry);
  }
  return [...out];
}

function documentIds(value: unknown, field: string): string[] | undefined {
  const ids = stringList(value, field, CLIENT_TOKEN_MAX_DOCS, MAX_DOC_ID_LENGTH);
  for (const id of ids ?? []) {
    try { parseDocId(id); }
    catch (error) { throw new LiveError("invalid", `${field}: ${(error as Error).message}`); }
  }
  return ids;
}

export async function mintClientToken(
  project: Pick<LiveProjectConfig, "authConfig" | "signingSecret">,
  body: Record<string, unknown>,
  nowMs: number,
  scope?: string | import("./stream-session").StreamRouteClaim,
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

  const docs = documentIds(body.docs, "docs");
  const docsRead = documentIds(body.docsRead, "docsRead");
  const docPrefixes = stringList(body.docPrefixes, "docPrefixes", CLIENT_TOKEN_MAX_TOPIC_PREFIXES);
  for (const prefix of docPrefixes ?? []) {
    try { parseDocId(prefix.endsWith("/") ? prefix + "x" : prefix); }
    catch { throw new LiveError("invalid", 'docPrefixes entries must include the space, such as "world/" or "world/team-1:".'); }
    if (prefix.startsWith(DOC_USER_SPACE + "/")) throw new LiveError("invalid", "Personal documents can only be granted one by one, with docs.");
  }

  const ttlRaw = body.expiresInSeconds ?? CLIENT_TOKEN_DEFAULT_TTL_SECONDS;
  if (typeof ttlRaw !== "number" || !Number.isFinite(ttlRaw) || ttlRaw <= 0) {
    throw new LiveError("invalid", "expiresInSeconds must be a positive number.");
  }
  const ttl = Math.min(Math.floor(ttlRaw), CLIENT_TOKEN_MAX_TTL_SECONDS);
  if (ttl < 1) throw new LiveError("invalid", "expiresInSeconds must be at least 1.");

  const iat = Math.floor(nowMs / 1000);
  const payload: Record<string, unknown> = { sub: id, iat, exp: iat + ttl };
  if (scope) {
    if (ttl > 900 || topicPrefixes || docs || docsRead || docPrefixes) throw new LiveError("invalid", "Scoped tokens require exact topics and a lifetime of at most 900 seconds.");
    payload.andromedusScoped = true;
    // Old workers reject scoped credentials on normal routes and require
    // a grant ID on tenant routes. Never give a stream ticket that ID.
    if (typeof scope === "string") payload.jti = scope;
    else payload.andromedusStream = scope;
  }
  if (name !== undefined) payload.name = name;
  if (email !== undefined) payload.email = email;
  // Copy only application data. Never merge arbitrary JWT fields.
  const custom = body.claims as Record<string, unknown> | undefined;
  if (custom !== undefined) {
    if (!custom || typeof custom !== "object" || Array.isArray(custom))
      throw new LiveError("invalid", "claims must be an object.");
    if (scope) throw new LiveError("invalid", "Scoped tokens cannot grant application claims.");
    if (custom.room !== undefined) {
      if (typeof custom.room !== "string" || !custom.room.trim() || custom.room.length > 128)
        throw new LiveError("invalid", "claims.room must be a non-empty string of at most 128 characters.");
      payload.room = custom.room;
    }
    if (custom.app !== undefined) {
      if (!custom.app || typeof custom.app !== "object" || Array.isArray(custom.app) ||
          new TextEncoder().encode(JSON.stringify(custom.app)).byteLength > 1024)
        throw new LiveError("invalid", "claims.app must be an object of at most 1024 JSON bytes.");
      payload.app = custom.app;
    }
  }
  if (topics) payload.topics = topics;
  if (topicPrefixes) payload.topicPrefixes = topicPrefixes;
  if (docs) payload.docs = docs;
  if (docsRead) payload.docsRead = docsRead;
  if (docPrefixes) payload.docPrefixes = docPrefixes;
  // Satisfy the project's own issuer/audience checks.
  if (project.authConfig.issuer) payload.iss = project.authConfig.issuer;
  if (project.authConfig.audience) payload.aud = project.authConfig.audience;

  return { token: await signHs256Jwt(payload, project.signingSecret), expiresAt: (iat + ttl) * 1000 };
}
