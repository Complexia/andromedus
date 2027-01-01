import {
  LiveError,
  isManagedProvider,
  type LiveApiKeyRole,
  type LiveProjectApiKey,
  type LiveProjectAuthConfig,
  type LiveUser,
} from "./types";

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const VOLATILE_JWT_CLAIMS = new Set(["iat", "exp", "nbf", "jti"]);

function canonicalizeCacheValue(value: unknown, depth = 0): unknown {
  if (value === null || typeof value !== "object" || depth > 32) return value;
  if (Array.isArray(value)) {
    return value.map((item) => canonicalizeCacheValue(item, depth + 1));
  }
  const obj = value as Record<string, unknown>;
  const keys = Object.keys(obj).sort();
  const out: Record<string, unknown> = Object.create(null);
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i]!;
    const v = obj[k];
    if (v !== undefined) {
      out[k] = canonicalizeCacheValue(v, depth + 1);
    }
  }
  return out;
}

/**
 * Serializes a `LiveUser` principal into a deterministic cache key string.
 * Strips volatile per-token JWT claims (`iat`, `exp`, `nbf`, `jti`) and
 * canonicalizes claim key ordering without mutating `user` or `user.claims`.
 */
export function serializeCachePrincipal(user: LiveUser | null): string {
  if (!user) return "";
  const normalized: Record<string, unknown> = { id: user.id };
  if (user.isAnonymous !== undefined) normalized.isAnonymous = user.isAnonymous;
  if (user.provider !== undefined) normalized.provider = user.provider;
  if (user.email !== undefined) normalized.email = user.email;
  if (user.name !== undefined) normalized.name = user.name;
  if (user.image !== undefined) normalized.image = user.image;
  if (user.claims !== undefined) {
    const strippedClaims: Record<string, unknown> = {};
    const claimKeys = Object.keys(user.claims).sort();
    for (let i = 0; i < claimKeys.length; i++) {
      const k = claimKeys[i]!;
      if (VOLATILE_JWT_CLAIMS.has(k)) continue;
      const v = user.claims[k];
      if (v !== undefined) {
        strippedClaims[k] = canonicalizeCacheValue(v, 1);
      }
    }
    normalized.claims = strippedClaims;
  }
  return JSON.stringify(normalized);
}

export function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).padStart(2, "0");
  }
  return out;
}

export function timingSafeEqual(a: Uint8Array, b: Uint8Array): boolean {
  const maxLen = Math.max(a.length, b.length);
  let diff = a.length ^ b.length;
  for (let i = 0; i < maxLen; i++) {
    diff |= (a[i] ?? 0) ^ (b[i] ?? 0);
  }
  return diff === 0;
}

export function timingSafeEqualStrings(a: string, b: string): boolean {
  return timingSafeEqual(encoder.encode(a), encoder.encode(b));
}

export async function sha256Hex(input: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", encoder.encode(input));
  return bytesToHex(new Uint8Array(digest));
}

export async function sha256HexBytes(bytes: Uint8Array): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", bytes as BufferSource);
  return bytesToHex(new Uint8Array(digest));
}

const BASE64URL_RE = /^[A-Za-z0-9_-]*$/;

export function base64UrlEncodeBytes(bytes: Uint8Array): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) {
    binary += String.fromCharCode(bytes[i]!);
  }
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

export function base64UrlEncodeString(value: string): string {
  return base64UrlEncodeBytes(encoder.encode(value));
}

export function base64UrlDecodeToBytes(input: string): Uint8Array {
  if (!input || !BASE64URL_RE.test(input)) {
    throw new LiveError("unauthorized", "Malformed base64url segment.");
  }
  const normalized = input.replace(/-/g, "+").replace(/_/g, "/");
  const padLen = (4 - (normalized.length % 4)) % 4;
  const padded = normalized + "=".repeat(padLen);
  let binary: string;
  try {
    binary = atob(padded);
  } catch {
    throw new LiveError("unauthorized", "Malformed base64url segment.");
  }
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    bytes[i] = binary.charCodeAt(i);
  }
  return bytes;
}

export function base64UrlDecodeString(input: string): string {
  return decoder.decode(base64UrlDecodeToBytes(input));
}

// ---------------------------------------------------------------------------
// API Key verification
// ---------------------------------------------------------------------------

const API_KEY_HASH_CACHE = new Map<string, Uint8Array>();
const MAX_API_KEY_HASH_CACHE = 256;

function getCachedKeyHashBytes(input: string): Uint8Array | undefined {
  const cached = API_KEY_HASH_CACHE.get(input);
  if (cached) {
    // LRU touch
    API_KEY_HASH_CACHE.delete(input);
    API_KEY_HASH_CACHE.set(input, cached);
  }
  return cached;
}

function cacheMatchedKeyHashBytes(input: string, bytes: Uint8Array): void {
  if (API_KEY_HASH_CACHE.has(input)) {
    API_KEY_HASH_CACHE.delete(input);
  } else if (API_KEY_HASH_CACHE.size >= MAX_API_KEY_HASH_CACHE) {
    const oldest = API_KEY_HASH_CACHE.keys().next().value;
    if (oldest !== undefined) API_KEY_HASH_CACHE.delete(oldest);
  }
  API_KEY_HASH_CACHE.set(input, bytes);
}

const KEY_HASH_BYTES_CACHE = new WeakMap<LiveProjectApiKey, Uint8Array>();

function candidateKeyHashBytes(candidate: LiveProjectApiKey): Uint8Array {
  let bytes = KEY_HASH_BYTES_CACHE.get(candidate);
  if (!bytes) {
    bytes = encoder.encode(candidate.keyHash.trim().toLowerCase());
    KEY_HASH_BYTES_CACHE.set(candidate, bytes);
  }
  return bytes;
}

export async function verifyApiKey(
  key: string | null | undefined,
  apiKeys: LiveProjectApiKey[],
  allowedRoles: LiveApiKeyRole[],
): Promise<LiveProjectApiKey | null> {
  if (!key || typeof key !== "string") return null;
  const trimmed = key.trim();
  if (trimmed.length === 0) return null;
  const cached = getCachedKeyHashBytes(trimmed);
  const hashBytes = cached ?? encoder.encode(await sha256Hex(trimmed));
  let matched: LiveProjectApiKey | null = null;

  for (let i = 0; i < apiKeys.length; i++) {
    const candidate = apiKeys[i]!;
    if (!allowedRoles.includes(candidate.role)) continue;
    if (timingSafeEqual(hashBytes, candidateKeyHashBytes(candidate))) {
      matched = candidate;
    }
  }
  // Only cache valid matched keys so invalid keys/JWTs cannot evict real keys.
  if (matched && !cached) {
    cacheMatchedKeyHashBytes(trimmed, hashBytes);
  }
  return matched;
}

// ---------------------------------------------------------------------------
// Universal Web Crypto JWT verification (RS256, ES256, EdDSA via JWKS + HS256)
// ---------------------------------------------------------------------------

type AsymmetricJwtAlg = "RS256" | "ES256" | "EdDSA";

interface JwtHeader {
  alg?: unknown;
  kid?: unknown;
  typ?: unknown;
}

interface JwkEntry extends JsonWebKey {
  kid?: string;
}

interface CachedJwks {
  keys: JwkEntry[];
  imported: Map<string, CryptoKey>;
  fetchedAt: number;
  lastForceRefreshAt: number;
}

const BLOCKED_SSRF_HOSTS = new Set([
  "localhost",
  "localhost.localdomain",
  "metadata.google.internal",
  "metadata.goog",
  "host.docker.internal",
  "gateway.docker.internal",
  "0.0.0.0",
  "::",
  "::1",
  "0:0:0:0:0:0:0:1",
  "0:0:0:0:0:0:0:0",
]);

function parseIpv6Hextets(raw: string): number[] | null {
  let addr = raw;
  const zoneIdx = addr.indexOf("%");
  if (zoneIdx !== -1) {
    addr = addr.slice(0, zoneIdx);
  }
  if (!addr) return null;

  // Handle trailing embedded IPv4 dotted quad (e.g. ::ffff:127.0.0.1 or 64:ff9b::10.0.0.1)
  const lastColon = addr.lastIndexOf(":");
  if (lastColon !== -1 && addr.slice(lastColon + 1).includes(".")) {
    const ipv4Part = addr.slice(lastColon + 1);
    const ipv4Match = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(ipv4Part);
    if (!ipv4Match) return null;
    const rawOctets = [ipv4Match[1]!, ipv4Match[2]!, ipv4Match[3]!, ipv4Match[4]!];
    if (rawOctets.some((o) => o.length > 1 && o.startsWith("0"))) return null;
    const octets = rawOctets.map(Number);
    if (octets.some((n) => !Number.isInteger(n) || n < 0 || n > 255)) return null;
    const hi = ((octets[0]! << 8) | octets[1]!).toString(16);
    const lo = ((octets[2]! << 8) | octets[3]!).toString(16);
    addr = `${addr.slice(0, lastColon + 1)}${hi}:${lo}`;
  }

  const halves = addr.split("::");
  if (halves.length > 2) return null;
  const left = halves[0] ? halves[0].split(":") : [];
  const right = halves.length === 2 && halves[1] ? halves[1].split(":") : [];
  const missing = halves.length === 2 ? 8 - (left.length + right.length) : 0;
  if (halves.length === 2 ? missing < 1 : left.length !== 8) {
    return null;
  }

  const groups = halves.length === 2 ? [...left, ...Array.from({ length: missing }, () => "0"), ...right] : left;
  if (groups.length !== 8) return null;

  const hextets: number[] = [];
  for (const g of groups) {
    if (!/^[0-9a-f]{1,4}$/.test(g)) return null;
    hextets.push(parseInt(g, 16));
  }
  return hextets;
}

export function isPrivateOrLoopbackHost(hostname: string): boolean {
  let host = hostname.trim().toLowerCase().replace(/\.+$/, "");
  if (host.startsWith("[") && host.endsWith("]")) {
    host = host.slice(1, -1);
  }
  if (!host) return true;
  if (BLOCKED_SSRF_HOSTS.has(host)) return true;
  if (
    host.endsWith(".localhost") ||
    host.endsWith(".local") ||
    host.endsWith(".internal") ||
    host.endsWith(".arpa")
  ) {
    return true;
  }

  // Full IPv6 SSRF range parsing (fail-closed on malformed IPv6)
  if (host.includes(":")) {
    const h = parseIpv6Hextets(host);
    if (!h) return true;
    const [h0, h1, h2, h3, h4, h5, h6, h7] = h as [
      number,
      number,
      number,
      number,
      number,
      number,
      number,
      number,
    ];

    // ::/128 (unspecified), ::1/128 (loopback), and deprecated ::/96 IPv4-compatible
    if (h0 === 0 && h1 === 0 && h2 === 0 && h3 === 0 && h4 === 0 && h5 === 0) {
      return true;
    }
    // ::ffff:0:0/96 (IPv4-mapped IPv6) -> recursively validate embedded IPv4
    if (h0 === 0 && h1 === 0 && h2 === 0 && h3 === 0 && h4 === 0 && h5 === 0xffff) {
      const ipv4 = `${(h6 >> 8) & 0xff}.${h6 & 0xff}.${(h7 >> 8) & 0xff}.${h7 & 0xff}`;
      return isPrivateOrLoopbackHost(ipv4);
    }
    // ::ffff:0:0:0/96 (IPv4-translated)
    if (h0 === 0 && h1 === 0 && h2 === 0 && h3 === 0 && h4 === 0xffff && h5 === 0) {
      return true;
    }
    // 64:ff9b::/96 (NAT64 well-known) and 64:ff9b:1::/48 (NAT64 local-use)
    if (h0 === 0x0064 && h1 === 0xff9b) {
      if (h2 === 0 && h3 === 0 && h4 === 0 && h5 === 0) return true;
      if (h2 === 0x0001) return true;
    }
    // 100::/64 (discard-only)
    if (h0 === 0x0100 && h1 === 0 && h2 === 0 && h3 === 0) return true;
    // 2001::/32 (Teredo tunneling)
    if (h0 === 0x2001 && h1 === 0x0000) return true;
    // 2002::/16 (6to4 tunneling)
    if (h0 === 0x2002) return true;
    // fc00::/7 (unique local)
    if ((h0 & 0xfe00) === 0xfc00) return true;
    // fe80::/10 (link-local)
    if ((h0 & 0xffc0) === 0xfe80) return true;
    // fec0::/10 (deprecated site-local)
    if ((h0 & 0xffc0) === 0xfec0) return true;
    // ff00::/8 (multicast)
    if ((h0 & 0xff00) === 0xff00) return true;

    return false;
  }

  // Dotted IPv4 (including octal-prefixed octets like 0177.0.0.1)
  const ipv4Match = /^(\d{1,4})\.(\d{1,4})\.(\d{1,4})\.(\d{1,4})$/.exec(host);
  if (ipv4Match) {
    const octets = [ipv4Match[1]!, ipv4Match[2]!, ipv4Match[3]!, ipv4Match[4]!];
    if (octets.some((o) => o.length > 1 && o.startsWith("0"))) return true;
    const nums = octets.map(Number);
    if (nums.some((n) => !Number.isInteger(n) || n < 0 || n > 255)) return true;
    const [a, b] = [nums[0]!, nums[1]!];
    if (a === 0 || a === 10 || a === 127) return true;
    if (a === 169 && b === 254) return true; // link-local / cloud metadata
    if (a === 172 && b >= 16 && b <= 31) return true;
    if (a === 192 && b === 168) return true;
    if (a === 100 && b >= 64 && b <= 127) return true; // CGNAT 100.64.0.0/10
    if (a >= 224) return true; // multicast / reserved
    return false;
  }

  // Integer / octal / hex IPv4 literals (e.g. http://2130706433 or http://0x7f000001)
  if (/^(0x[0-9a-f]+|0[0-7]+|\d+)$/i.test(host)) {
    return true;
  }

  return false;
}

function validateJwksUrl(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed || trimmed.length > 1024) {
    throw new LiveError("invalid", "JWKS URL is invalid or exceeds maximum length (1024 chars).");
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new LiveError("invalid", `Invalid JWKS URL ${JSON.stringify(raw)}.`);
  }
  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    throw new LiveError("invalid", "JWKS URL must use http:// or https://.");
  }
  if (parsed.username || parsed.password) {
    throw new LiveError("invalid", "JWKS URL must not contain embedded credentials.");
  }
  if (isPrivateOrLoopbackHost(parsed.hostname)) {
    throw new LiveError(
      "forbidden",
      "JWKS URL cannot target localhost, loopback, metadata, or private network addresses.",
      403,
    );
  }
  return parsed.toString();
}

async function readBoundedResponseText(res: Response, maxBytes: number): Promise<string> {
  const contentLength = res.headers.get("content-length");
  if (contentLength) {
    const parsed = Number(contentLength);
    if (Number.isFinite(parsed) && parsed > maxBytes) {
      await res.body?.cancel().catch(() => {});
      throw new LiveError("unavailable", `JWKS response exceeds maximum allowed size (${maxBytes} bytes).`, 503);
    }
  }
  if (!res.body) {
    const text = await res.text();
    if (encoder.encode(text).byteLength > maxBytes) {
      throw new LiveError("unavailable", `JWKS response exceeds maximum allowed size (${maxBytes} bytes).`, 503);
    }
    return text;
  }
  const reader = res.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value) continue;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => {});
        throw new LiveError("unavailable", `JWKS response exceeds maximum allowed size (${maxBytes} bytes).`, 503);
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  if (total === 0) return "";
  const combined = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return decoder.decode(combined);
}

const JWKS_CACHE_TTL_MS = 5 * 60_000;
const JWKS_FORCE_REFRESH_COOLDOWN_MS = 30_000;
const JWKS_FAILURE_COOLDOWN_MS = 15_000;
const JWKS_FETCH_TIMEOUT_MS = 5_000;
const MAX_JWKS_BODY_BYTES = 128 * 1024;
const MAX_JWKS_KEYS = 32;
const MAX_JWKS_CACHE_ENTRIES = 1_000;
const MAX_INLINE_JWKS_IMPORT_CACHE = 256;
const jwksCache = new Map<string, CachedJwks>();
const jwksFailureTimestamps = new Map<string, number>();
const inlineJwksImportedKeys = new Map<string, CryptoKey>();

function recordJwksFailure(url: string, nowMs: number): void {
  if (jwksFailureTimestamps.size >= MAX_JWKS_CACHE_ENTRIES && !jwksFailureTimestamps.has(url)) {
    const oldestKey = jwksFailureTimestamps.keys().next().value;
    if (oldestKey !== undefined) {
      jwksFailureTimestamps.delete(oldestKey);
    }
  }
  jwksFailureTimestamps.set(url, nowMs);
}

export function clearJwksCache(url?: string): void {
  if (url) {
    jwksCache.delete(url);
    jwksFailureTimestamps.delete(url);
  } else {
    jwksCache.clear();
    jwksFailureTimestamps.clear();
    inlineJwksImportedKeys.clear();
  }
}

async function fetchJwks(
  rawJwksUrl: string,
  opts: { fetchImpl: typeof fetch; nowMs: number; forceRefresh?: boolean },
): Promise<CachedJwks> {
  const jwksUrl = validateJwksUrl(rawJwksUrl);
  const existing = jwksCache.get(jwksUrl);
  if (!opts.forceRefresh && existing && opts.nowMs - existing.fetchedAt < JWKS_CACHE_TTL_MS) {
    return existing;
  }
  if (
    opts.forceRefresh &&
    existing &&
    existing.lastForceRefreshAt > 0 &&
    opts.nowMs - existing.lastForceRefreshAt < JWKS_FORCE_REFRESH_COOLDOWN_MS
  ) {
    return existing;
  }

  const lastFailedAt = jwksFailureTimestamps.get(jwksUrl);
  if (lastFailedAt !== undefined && opts.nowMs - lastFailedAt < JWKS_FAILURE_COOLDOWN_MS) {
    if (existing) {
      return existing;
    }
    throw new LiveError("unavailable", "JWKS endpoint recently failed; backing off.", 503);
  }

  let res: Response;
  try {
    // Call fetch directly so Workers never receives opts as its receiver.
    const { fetchImpl } = opts;
    res = await fetchImpl(jwksUrl, {
      method: "GET",
      headers: { accept: "application/json" },
      redirect: "manual",
      signal: AbortSignal.timeout(JWKS_FETCH_TIMEOUT_MS),
    });
  } catch (err) {
    recordJwksFailure(jwksUrl, opts.nowMs);
    throw new LiveError(
      "unavailable",
      `Failed to fetch JWKS from ${jwksUrl}: ${err instanceof Error ? err.message : String(err)}`,
      503,
    );
  }

  if (!res.ok) {
    await res.body?.cancel().catch(() => {});
    recordJwksFailure(jwksUrl, opts.nowMs);
    throw new LiveError("unavailable", `JWKS endpoint returned HTTP ${res.status}.`, 503);
  }

  let body: { keys?: unknown };
  try {
    const text = await readBoundedResponseText(res, MAX_JWKS_BODY_BYTES);
    body = JSON.parse(text) as { keys?: unknown };
  } catch (err) {
    recordJwksFailure(jwksUrl, opts.nowMs);
    if (err instanceof LiveError) throw err;
    throw new LiveError("unavailable", "JWKS endpoint returned invalid JSON.", 503);
  }

  if (!Array.isArray(body?.keys)) {
    recordJwksFailure(jwksUrl, opts.nowMs);
    throw new LiveError("unavailable", "JWKS response is missing a valid keys array.", 503);
  }

  jwksFailureTimestamps.delete(jwksUrl);

  if (jwksCache.size >= MAX_JWKS_CACHE_ENTRIES && !jwksCache.has(jwksUrl)) {
    const oldestKey = jwksCache.keys().next().value;
    if (oldestKey !== undefined) {
      jwksCache.delete(oldestKey);
    }
  }

  const entry: CachedJwks = {
    keys: (body.keys as JwkEntry[]).slice(0, MAX_JWKS_KEYS),
    imported: new Map(),
    fetchedAt: opts.nowMs,
    lastForceRefreshAt: opts.forceRefresh ? opts.nowMs : (existing?.lastForceRefreshAt ?? 0),
  };
  jwksCache.set(jwksUrl, entry);
  return entry;
}

function jwkMatchesAlgorithm(jwk: unknown, alg: AsymmetricJwtAlg): jwk is JwkEntry {
  if (!jwk || typeof jwk !== "object" || Array.isArray(jwk)) return false;
  const candidate = jwk as JwkEntry;
  if (candidate.use && candidate.use !== "sig") return false;
  if (candidate.alg && candidate.alg !== alg) return false;
  if (alg === "RS256") return candidate.kty === "RSA";
  if (alg === "ES256") return candidate.kty === "EC" && candidate.crv === "P-256";
  return candidate.kty === "OKP" && candidate.crv === "Ed25519";
}

function findMatchingJwks(keys: JwkEntry[], alg: AsymmetricJwtAlg, kid?: string): JwkEntry[] {
  const compatible = keys.filter((k) => jwkMatchesAlgorithm(k, alg));
  if (kid) {
    return compatible.filter((k) => k.kid === kid);
  }
  return compatible;
}

function getJwkCacheKey(jwk: JwkEntry, alg: AsymmetricJwtAlg): string {
  return `${alg}:${jwk.kid ?? ""}:${jwk.kty ?? ""}:${jwk.crv ?? ""}:${jwk.n ?? ""}:${jwk.e ?? ""}:${jwk.x ?? ""}:${jwk.y ?? ""}`;
}

function getImportAlgorithm(alg: AsymmetricJwtAlg) {
  if (alg === "RS256") return { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" } as const;
  if (alg === "ES256") return { name: "ECDSA", namedCurve: "P-256" } as const;
  return { name: "Ed25519" } as const;
}

function getVerifyAlgorithm(alg: AsymmetricJwtAlg) {
  if (alg === "RS256") return { name: "RSASSA-PKCS1-v1_5" } as const;
  if (alg === "ES256") return { name: "ECDSA", hash: "SHA-256" } as const;
  return { name: "Ed25519" } as const;
}

function hasValidAsymmetricSignatureLength(alg: AsymmetricJwtAlg, signature: Uint8Array): boolean {
  if ((alg === "ES256" || alg === "EdDSA") && signature.byteLength !== 64) {
    return false;
  }
  return true;
}

async function importJwkForAlg(
  imported: Map<string, CryptoKey>,
  jwk: JwkEntry,
  alg: AsymmetricJwtAlg,
  maxEntries?: number,
): Promise<CryptoKey> {
  const cacheKey = getJwkCacheKey(jwk, alg);
  const cached = imported.get(cacheKey);
  if (cached) return cached;

  const key = await crypto.subtle.importKey("jwk", jwk, getImportAlgorithm(alg), false, ["verify"]);
  if (maxEntries !== undefined && imported.size >= maxEntries && !imported.has(cacheKey)) {
    const oldestKey = imported.keys().next().value;
    if (oldestKey !== undefined) {
      imported.delete(oldestKey);
    }
  }
  imported.set(cacheKey, key);
  return key;
}

async function verifyInlineJwksSignature(
  signingInput: Uint8Array,
  signature: Uint8Array,
  alg: AsymmetricJwtAlg,
  kid: string | undefined,
  keys: readonly JsonWebKey[],
): Promise<boolean> {
  if (!hasValidAsymmetricSignatureLength(alg, signature)) {
    return false;
  }
  const boundedKeys = keys.slice(0, MAX_JWKS_KEYS) as JwkEntry[];
  const candidates = findMatchingJwks(boundedKeys, alg, kid);
  if (candidates.length === 0) {
    return false;
  }
  const verifyAlg = getVerifyAlgorithm(alg);
  for (const jwk of candidates) {
    try {
      const cryptoKey = await importJwkForAlg(inlineJwksImportedKeys, jwk, alg, MAX_INLINE_JWKS_IMPORT_CACHE);
      const ok = await crypto.subtle.verify(verifyAlg, cryptoKey, signature, signingInput);
      if (ok) return true;
    } catch {
      // Try next candidate JWK
    }
  }
  return false;
}

async function verifyJwksSignature(
  signingInput: Uint8Array,
  signature: Uint8Array,
  alg: AsymmetricJwtAlg,
  kid: string | undefined,
  jwksUrl: string,
  opts: { fetchImpl: typeof fetch; nowMs: number },
): Promise<boolean> {
  if (!hasValidAsymmetricSignatureLength(alg, signature)) {
    return false;
  }

  let cache = await fetchJwks(jwksUrl, { ...opts, forceRefresh: false });
  let candidates = findMatchingJwks(cache.keys, alg, kid);

  // Key rotation support: if kid is missing from cached JWKS, refresh once.
  if (candidates.length === 0) {
    cache = await fetchJwks(jwksUrl, { ...opts, forceRefresh: true });
    candidates = findMatchingJwks(cache.keys, alg, kid);
  }

  if (candidates.length === 0) {
    return false;
  }

  const verifyAlg = getVerifyAlgorithm(alg);

  const tryVerify = async (list: JwkEntry[], currentCache: CachedJwks): Promise<boolean> => {
    for (const jwk of list) {
      try {
        const cryptoKey = await importJwkForAlg(currentCache.imported, jwk, alg);
        const ok = await crypto.subtle.verify(verifyAlg, cryptoKey, signature, signingInput);
        if (ok) return true;
      } catch {
        // Try next candidate JWK
      }
    }
    return false;
  };

  if (await tryVerify(candidates, cache)) return true;

  // If signature failed on a cached key (e.g., key rotated under same kid), refresh once and retry.
  const refreshed = await fetchJwks(jwksUrl, { ...opts, forceRefresh: true });
  if (refreshed === cache) return false;
  const refreshedCandidates = findMatchingJwks(refreshed.keys, alg, kid);
  return tryVerify(refreshedCandidates, refreshed);
}

const HMAC_KEY_CACHE = new Map<string, Promise<CryptoKey>>();
const MAX_HMAC_KEY_CACHE = 128;

export function importHmacSha256KeyCached(secret: string): Promise<CryptoKey> {
  const cached = HMAC_KEY_CACHE.get(secret);
  if (cached) {
    HMAC_KEY_CACHE.delete(secret);
    HMAC_KEY_CACHE.set(secret, cached);
    return cached;
  }
  const keyPromise = crypto.subtle
    .importKey(
      "raw",
      encoder.encode(secret),
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["sign"],
    )
    .catch((err) => {
      if (HMAC_KEY_CACHE.get(secret) === keyPromise) HMAC_KEY_CACHE.delete(secret);
      throw err;
    });
  if (HMAC_KEY_CACHE.size >= MAX_HMAC_KEY_CACHE) {
    const oldest = HMAC_KEY_CACHE.keys().next().value;
    if (oldest !== undefined) HMAC_KEY_CACHE.delete(oldest);
  }
  HMAC_KEY_CACHE.set(secret, keyPromise);
  return keyPromise;
}

export async function computeHmacSha256(secret: string, data: Uint8Array): Promise<Uint8Array> {
  const key = await importHmacSha256KeyCached(secret);
  const sig = await crypto.subtle.sign("HMAC", key, data);
  return new Uint8Array(sig);
}

export async function signHs256Jwt(
  payload: Record<string, unknown>,
  secret: string,
  extraHeader: Record<string, unknown> = {},
): Promise<string> {
  const header = { alg: "HS256", typ: "JWT", ...extraHeader };
  const headerB64 = base64UrlEncodeString(JSON.stringify(header));
  const payloadB64 = base64UrlEncodeString(JSON.stringify(payload));
  const signingInput = `${headerB64}.${payloadB64}`;
  const sigBytes = await computeHmacSha256(secret, encoder.encode(signingInput));
  return `${signingInput}.${base64UrlEncodeBytes(sigBytes)}`;
}

/**
 * Signs a compact HMAC-SHA256 token (`<payloadB64>.<sigB64>`) for signed storage
 * upload/download URLs and external workflow callbacks.
 */
export async function signHmacToken(payload: Record<string, unknown>, secret: string): Promise<string> {
  if (!secret) {
    throw new LiveError("unavailable", "Signing secret is not configured.", 503);
  }
  const payloadB64 = base64UrlEncodeString(JSON.stringify(payload));
  const sigBytes = await computeHmacSha256(secret, encoder.encode(payloadB64));
  return `${payloadB64}.${base64UrlEncodeBytes(sigBytes)}`;
}

/**
 * Verifies a compact HMAC-SHA256 token signed by `signHmacToken`, validating
 * signature integrity and optional `exp` (epoch ms) expiration.
 */
export async function verifyHmacToken<T extends Record<string, unknown>>(
  token: string,
  secret: string,
  nowMs = Date.now(),
): Promise<T> {
  if (typeof token !== "string" || token.trim().length === 0) {
    throw new LiveError("unauthorized", "Missing signed token.", 401);
  }
  if (!secret) {
    throw new LiveError("unavailable", "Signing secret is not configured.", 503);
  }
  const parts = token.trim().split(".");
  if (parts.length !== 2 || !parts[0] || !parts[1]) {
    throw new LiveError("unauthorized", "Malformed signed token.", 401);
  }
  const [payloadB64, sigB64] = parts as [string, string];
  const expectedSig = await computeHmacSha256(secret, encoder.encode(payloadB64));
  let providedSig: Uint8Array;
  try {
    providedSig = base64UrlDecodeToBytes(sigB64);
  } catch {
    throw new LiveError("unauthorized", "Invalid signed token signature encoding.", 401);
  }
  if (!timingSafeEqual(expectedSig, providedSig)) {
    throw new LiveError("unauthorized", "Invalid signed token signature.", 401);
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(base64UrlDecodeString(payloadB64));
  } catch {
    throw new LiveError("unauthorized", "Invalid signed token payload.", 401);
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new LiveError("unauthorized", "Invalid signed token payload.", 401);
  }
  const obj = parsed as Record<string, unknown>;
  if (obj.exp !== undefined) {
    if (typeof obj.exp !== "number" || !Number.isFinite(obj.exp)) {
      throw new LiveError("unauthorized", "Invalid signed token expiration.", 401);
    }
    if (nowMs >= obj.exp) {
      throw new LiveError("unauthorized", "Signed token has expired.", 401);
    }
  }
  return obj as T;
}

export interface VerifiedJwtResult {
  user: LiveUser;
  expiresAt: number | null;
  payload: Record<string, unknown>;
  algorithm: "HS256" | AsymmetricJwtAlg;
}

// The control plane signs managed tokens on another host. Browsers use them
// immediately, so its clock may run slightly ahead of this one. This covers
// `iat` only: expiry and the five-minute lifetime stay exact.
const MANAGED_ISSUER_SKEW_SEC = 30;

export async function verifyJwt(
  token: string,
  config: { authConfig: LiveProjectAuthConfig; signingSecret: string; projectId?: string; protectedApp?: boolean; managedSigningSecret?: string },
  opts?: { nowSec?: number; fetchImpl?: typeof fetch; clockSkewSec?: number; scopedRealtime?: boolean; streamUpgrade?: boolean },
): Promise<VerifiedJwtResult> {
  if (typeof token !== "string" || token.trim().length === 0) {
    throw new LiveError("unauthorized", "Missing authentication token.");
  }

  const parts = token.trim().split(".");
  if (parts.length !== 3 || !parts[0] || !parts[1] || !parts[2]) {
    throw new LiveError("unauthorized", "Malformed JWT.");
  }

  const [headerB64, payloadB64, signatureB64] = parts as [string, string, string];

  let header: JwtHeader;
  let payload: Record<string, unknown>;
  try {
    header = JSON.parse(base64UrlDecodeString(headerB64)) as JwtHeader;
    const decodedPayload = JSON.parse(base64UrlDecodeString(payloadB64));
    if (!decodedPayload || typeof decodedPayload !== "object" || Array.isArray(decodedPayload)) {
      throw new Error("Payload must be a JSON object");
    }
    payload = decodedPayload as Record<string, unknown>;
  } catch (err) {
    if (err instanceof LiveError) throw err;
    throw new LiveError("unauthorized", "Invalid JWT JSON encoding.");
  }

  const alg = header.alg;
  if (alg !== "HS256" && alg !== "RS256" && alg !== "ES256" && alg !== "EdDSA") {
    throw new LiveError("unauthorized", `Unsupported JWT algorithm ${JSON.stringify(alg)}.`);
  }

  const mode = config.authConfig.mode;
  if (mode === "hs256" && alg !== "HS256") {
    throw new LiveError("unauthorized", `Algorithm ${alg} is not allowed in hs256 mode.`);
  }
  if (mode === "jwks" && alg !== "RS256" && alg !== "ES256" && alg !== "EdDSA") {
    throw new LiveError("unauthorized", `Algorithm ${alg} is not allowed in jwks mode.`);
  }

  const signingInput = encoder.encode(`${headerB64}.${payloadB64}`);
  const signatureBytes = base64UrlDecodeToBytes(signatureB64);
  const nowSec = opts?.nowSec ?? Math.floor(Date.now() / 1000);
  const clockSkewSec = opts?.clockSkewSec ?? 0;

  // Neither customer-issued tokens nor external issuers can claim a
  // managed identity. The control plane supplies a separate project key.
  const managed = (typeof payload.sub === "string" && /^amu_[a-f0-9]{40}$/.test(payload.sub)) ||
    payload.iss === "https://andromedus.dev/auth";
  if (config.protectedApp && !managed) throw new LiveError("unauthorized", "This project requires a managed app identity.");
  if (managed && alg !== "HS256") throw new LiveError("unauthorized", "Invalid Andromedus Auth signature.");
  let signatureValid = false;
  if (alg === "HS256") {
    const secret = managed ? config.managedSigningSecret : config.signingSecret;
    if (!secret) {
      throw new LiveError("unauthorized", "HS256 signing secret is not configured for this project.");
    }
    const expected = await computeHmacSha256(secret, signingInput);
    signatureValid = timingSafeEqual(expected, signatureBytes);
  } else {
    const kid = typeof header.kid === "string" && header.kid.length > 0 ? header.kid : undefined;
    const inlineKeys = config.authConfig.jwks?.keys;
    if (Array.isArray(inlineKeys) && inlineKeys.length > 0) {
      signatureValid = await verifyInlineJwksSignature(signingInput, signatureBytes, alg, kid, inlineKeys);
    } else {
      const jwksUrl = config.authConfig.jwksUrl?.trim();
      if (!jwksUrl) {
        throw new LiveError("unauthorized", "JWKS URL or inline JWKS is not configured for this project.");
      }
      signatureValid = await verifyJwksSignature(signingInput, signatureBytes, alg, kid, jwksUrl, {
        fetchImpl: opts?.fetchImpl ?? fetch,
        nowMs: nowSec * 1000,
      });
    }
  }

  if (!signatureValid) {
    throw new LiveError("unauthorized", "Invalid JWT signature.");
  }

  // A revocable realtime credential must never double as a regular session.
  if (payload.andromedusStream !== undefined) {
    const route = payload.andromedusStream as Partial<import("./stream-session").StreamRouteClaim> | null;
    if (!opts?.streamUpgrade || opts.scopedRealtime || alg !== "HS256" || !config.projectId ||
        payload.andromedusScoped !== true || route?.projectId !== config.projectId ||
        typeof route.hub !== "string" || typeof payload.exp !== "number" || payload.exp > nowSec + 900)
      throw new LiveError("unauthorized", "Invalid stream session or token purpose.");
  } else if ((payload.andromedusScoped === true) !== (opts?.scopedRealtime === true)) {
    throw new LiveError("unauthorized", "Wrong token purpose.");
  }

  // Validate temporal claims
  let expiresAt: number | null = null;
  if (payload.exp !== undefined) {
    if (typeof payload.exp !== "number" || !Number.isFinite(payload.exp)) {
      throw new LiveError("unauthorized", "Invalid JWT exp claim.");
    }
    if (nowSec - clockSkewSec >= payload.exp) {
      throw new LiveError("unauthorized", "JWT has expired.");
    }
    expiresAt = Math.floor(payload.exp * 1000);
  }

  if (payload.nbf !== undefined) {
    if (typeof payload.nbf !== "number" || !Number.isFinite(payload.nbf)) {
      throw new LiveError("unauthorized", "Invalid JWT nbf claim.");
    }
    if (nowSec + clockSkewSec < payload.nbf) {
      throw new LiveError("unauthorized", "JWT is not yet valid (nbf).");
    }
  }

  // Validate issuer
  const expectedIssuer = config.authConfig.issuer?.trim();
  if (expectedIssuer) {
    if (typeof payload.iss !== "string" || payload.iss !== expectedIssuer) {
      throw new LiveError("unauthorized", "JWT issuer mismatch.");
    }
  }

  // Validate audience
  const expectedAudience = config.authConfig.audience?.trim();
  if (expectedAudience) {
    const aud = payload.aud;
    const audMatches =
      (typeof aud === "string" && aud === expectedAudience) ||
      (Array.isArray(aud) && aud.some((entry) => typeof entry === "string" && entry === expectedAudience));
    if (!audMatches) {
      throw new LiveError("unauthorized", "JWT audience mismatch.");
    }
  }

  // Extract subject
  if (typeof payload.sub !== "string" || payload.sub.trim().length === 0) {
    throw new LiveError("unauthorized", "JWT is missing a valid sub claim.");
  }

  const provider = payload.provider;
  if (managed && (
    alg !== "HS256" || (mode !== "hs256" && mode !== "mixed") ||
    !config.projectId || payload.aud !== config.projectId || payload.iss !== "https://andromedus.dev/auth" ||
    !/^amu_[a-f0-9]{40}$/.test(payload.sub) || !expiresAt ||
    typeof payload.iat !== "number" || payload.iat > nowSec + Math.max(clockSkewSec, MANAGED_ISSUER_SKEW_SEC) || expiresAt > (payload.iat + 300) * 1000 ||
    !isManagedProvider(provider) ||
    !config.authConfig.managed?.[provider] || payload.isAnonymous !== (provider === "guest")
  )) throw new LiveError("unauthorized", "Invalid or disabled Andromedus Auth identity.");

  const user: LiveUser = {
    id: payload.sub,
    ...(managed && {
      provider: provider as LiveUser["provider"],
      isAnonymous: provider === "guest",
    }),
    email: typeof payload.email === "string" ? payload.email : null,
    name: typeof payload.name === "string" ? payload.name : null,
    image:
      typeof payload.picture === "string"
        ? payload.picture
        : typeof payload.image === "string"
          ? payload.image
          : null,
    claims: payload,
  };

  return {
    user,
    expiresAt,
    payload,
    algorithm: alg,
  };
}

export interface VerifiedConsoleObsToken {
  sub: string;
  projectId: string;
  slug: string;
  hub?: string;
  role: "console_obs";
  expiresAt: number;
  payload: Record<string, unknown>;
}

/**
 * Verifies a short-lived HS256 JWT minted by the Andromedus Console control plane
 * for read-only Console Observer WebSocket connections.
 */
export async function verifyConsoleObsJwt(
  token: string,
  secret: string,
  expectedSlug: string,
  opts?: { nowSec?: number; clockSkewSec?: number },
): Promise<VerifiedConsoleObsToken> {
  if (typeof token !== "string" || token.trim().length === 0) {
    throw new LiveError("unauthorized", "Missing console observer token.", 401);
  }
  if (!secret) {
    throw new LiveError("unavailable", "Control plane secret is not configured.", 503);
  }

  const parts = token.trim().split(".");
  if (parts.length !== 3 || !parts[0] || !parts[1] || !parts[2]) {
    throw new LiveError("unauthorized", "Malformed console observer JWT.", 401);
  }

  const [headerB64, payloadB64, signatureB64] = parts as [string, string, string];
  let header: JwtHeader;
  let payload: Record<string, unknown>;
  try {
    header = JSON.parse(base64UrlDecodeString(headerB64)) as JwtHeader;
    const decodedPayload = JSON.parse(base64UrlDecodeString(payloadB64));
    if (!decodedPayload || typeof decodedPayload !== "object" || Array.isArray(decodedPayload)) {
      throw new Error("Payload must be a JSON object");
    }
    payload = decodedPayload as Record<string, unknown>;
  } catch (err) {
    if (err instanceof LiveError) throw err;
    throw new LiveError("unauthorized", "Invalid console observer JWT encoding.", 401);
  }

  if (header.alg !== "HS256") {
    throw new LiveError("unauthorized", "Console observer JWT must use HS256.", 401);
  }

  let providedSig: Uint8Array;
  try {
    providedSig = base64UrlDecodeToBytes(signatureB64);
  } catch {
    throw new LiveError("unauthorized", "Invalid console observer JWT signature encoding.", 401);
  }

  const signingInput = encoder.encode(`${headerB64}.${payloadB64}`);
  const expectedSig = await computeHmacSha256(secret, signingInput);
  if (!timingSafeEqual(expectedSig, providedSig)) {
    throw new LiveError("unauthorized", "Invalid console observer JWT signature.", 401);
  }

  const nowSec = opts?.nowSec ?? Math.floor(Date.now() / 1000);
  const skew = opts?.clockSkewSec ?? 0;

  if (typeof payload.exp !== "number" || !Number.isFinite(payload.exp)) {
    throw new LiveError("unauthorized", "Console observer JWT is missing exp claim.", 401);
  }
  if (payload.exp <= nowSec - skew) {
    throw new LiveError("unauthorized", "Console observer JWT has expired.", 401);
  }
  if (payload.nbf !== undefined) {
    if (typeof payload.nbf !== "number" || !Number.isFinite(payload.nbf) || payload.nbf > nowSec + 30) {
      throw new LiveError("unauthorized", "Console observer JWT is not yet valid.", 401);
    }
  }

  if (payload.aud !== "andromedus-console") {
    throw new LiveError("forbidden", "Invalid console observer JWT audience.", 403);
  }
  if (payload.role !== "console_obs") {
    throw new LiveError("forbidden", "Invalid console observer JWT role.", 403);
  }
  if (typeof payload.sub !== "string" || payload.sub.trim().length === 0) {
    throw new LiveError("unauthorized", "Console observer JWT is missing sub claim.", 401);
  }

  const tokenSlug = typeof payload.slug === "string" ? payload.slug.trim().toLowerCase() : "";
  const routeSlug = expectedSlug.trim().toLowerCase();
  if (!tokenSlug || tokenSlug !== routeSlug) {
    throw new LiveError("forbidden", "Console observer JWT slug does not match project.", 403);
  }

  const tokenProjectId = typeof payload.projectId === "string" ? payload.projectId.trim() : "";
  if (!tokenProjectId) {
    throw new LiveError("forbidden", "Console observer JWT is missing projectId claim.", 403);
  }

  return {
    sub: payload.sub.trim(),
    projectId: tokenProjectId,
    slug: routeSlug,
    hub: typeof payload.hub === "string" && payload.hub.trim() ? payload.hub.trim() : undefined,
    role: "console_obs",
    expiresAt: payload.exp * 1000,
    payload,
  };
}

// ---------------------------------------------------------------------------
// CORS & Origin allowlist
// ---------------------------------------------------------------------------

function normalizePort(url: URL): string {
  if (url.port) return url.port;
  return url.protocol === "https:" ? "443" : "80";
}

function matchOriginPattern(parsedOrigin: URL, rawPattern: string): boolean {
  const pattern = rawPattern.trim().replace(/\/+$/, "");
  if (!pattern) return false;
  if (pattern === "*") return true;

  // Wildcard subdomain pattern: https://*.example.com or http://*.example.com:3000
  const wildcardMatch = /^(https?):\/\/\*\.([^/:]+)(?::(\d+))?$/i.exec(pattern);
  if (wildcardMatch) {
    const proto = `${wildcardMatch[1]!.toLowerCase()}:`;
    const baseDomain = wildcardMatch[2]!.toLowerCase();
    const expectedPort = wildcardMatch[3] ?? (proto === "https:" ? "443" : "80");

    if (parsedOrigin.protocol !== proto) return false;
    if (normalizePort(parsedOrigin) !== expectedPort) return false;

    const host = parsedOrigin.hostname.toLowerCase();
    return host.length > baseDomain.length + 1 && host.endsWith(`.${baseDomain}`);
  }

  // Exact origin match
  try {
    const parsedPattern = new URL(pattern);
    return (
      parsedPattern.protocol === parsedOrigin.protocol &&
      parsedPattern.hostname.toLowerCase() === parsedOrigin.hostname.toLowerCase() &&
      normalizePort(parsedPattern) === normalizePort(parsedOrigin)
    );
  } catch {
    return false;
  }
}

/**
 * Checks whether an Origin header is permitted by the project's allowlist.
 * Non-browser native clients (Expo, iOS, Node, Bun, Rust) omit `Origin` and are always allowed.
 */
export function isOriginAllowed(origin: string | null | undefined, allowedOrigins: string[]): boolean {
  if (!origin) return true;

  let parsedOrigin: URL;
  try {
    parsedOrigin = new URL(origin);
  } catch {
    return false;
  }

  if (parsedOrigin.protocol !== "http:" && parsedOrigin.protocol !== "https:") {
    return false;
  }

  for (const pattern of allowedOrigins) {
    if (matchOriginPattern(parsedOrigin, pattern)) {
      return true;
    }
  }
  return false;
}

export function buildCorsHeaders(origin: string | null, allowedOrigins: string[]): Headers {
  const headers = new Headers();
  if (origin && isOriginAllowed(origin, allowedOrigins)) {
    headers.set("access-control-allow-origin", origin);
    headers.set("vary", "Origin");
  } else if (!origin && allowedOrigins.includes("*")) {
    headers.set("access-control-allow-origin", "*");
  }
  headers.set("access-control-allow-methods", "GET, POST, PUT, DELETE, OPTIONS");
  headers.set(
    "access-control-allow-headers",
    "Authorization, Content-Type, X-Andromedus-Key, X-Andromedus-Publishable-Key, X-Andromedus-Callback-Token, X-Durango-Live-Key, X-Durango-Publishable-Key",
  );
  headers.set("access-control-max-age", "86400");
  return headers;
}

// ---------------------------------------------------------------------------
// Outgoing HMAC-SHA256 Webhook signer
// ---------------------------------------------------------------------------

export const WEBHOOK_SIGNATURE_HEADER = "X-Andromedus-Signature";
export const WEBHOOK_TIMESTAMP_HEADER = "X-Andromedus-Timestamp";
export const LEGACY_WEBHOOK_SIGNATURE_HEADER = "X-Durango-Live-Signature";
export const LEGACY_WEBHOOK_TIMESTAMP_HEADER = "X-Durango-Live-Timestamp";

export interface SignedWebhookHeaders {
  signature: string;
  header: string;
  timestamp: string;
}

export async function signWebhookPayload(
  secret: string,
  timestamp: number,
  body: string,
): Promise<SignedWebhookHeaders> {
  const ts = String(Math.floor(timestamp));
  const payloadBytes = encoder.encode(`${ts}.${body}`);
  const mac = await computeHmacSha256(secret, payloadBytes);
  const signature = bytesToHex(mac);
  return {
    signature,
    header: `v1=${signature}`,
    timestamp: ts,
  };
}

export async function verifyWebhookSignature(
  secret: string,
  timestamp: number | string,
  body: string,
  signatureHeader: string,
): Promise<boolean> {
  if (!signatureHeader || !signatureHeader.startsWith("v1=")) return false;
  const provided = signatureHeader.slice(3).trim().toLowerCase();
  if (!provided) return false;
  const tsNum = typeof timestamp === "number" ? timestamp : Number(timestamp);
  if (!Number.isFinite(tsNum)) return false;
  const expected = await signWebhookPayload(secret, tsNum, body);
  return timingSafeEqualStrings(expected.signature, provided);
}
