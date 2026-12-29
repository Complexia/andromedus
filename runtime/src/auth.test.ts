import { afterEach, describe, expect, test } from "bun:test";
import {
  LEGACY_WEBHOOK_SIGNATURE_HEADER,
  LEGACY_WEBHOOK_TIMESTAMP_HEADER,
  WEBHOOK_SIGNATURE_HEADER,
  WEBHOOK_TIMESTAMP_HEADER,
  base64UrlEncodeBytes,
  base64UrlEncodeString,
  buildCorsHeaders,
  clearJwksCache,
  isOriginAllowed,
  isPrivateOrLoopbackHost,
  serializeCachePrincipal,
  sha256Hex,
  signHs256Jwt,
  signWebhookPayload,
  verifyApiKey,
  verifyJwt,
  verifyWebhookSignature,
} from "./auth";
import type { LiveProjectApiKey, LiveProjectAuthConfig } from "./types";

const encoder = new TextEncoder();

async function signAsymmetricJwt(
  privateKey: CryptoKey,
  alg: "RS256" | "ES256" | "EdDSA",
  kid: string,
  payload: Record<string, unknown>,
): Promise<string> {
  const headerB64 = base64UrlEncodeString(JSON.stringify({ alg, typ: "JWT", kid }));
  const payloadB64 = base64UrlEncodeString(JSON.stringify(payload));
  const signingInput = `${headerB64}.${payloadB64}`;
  const signParams =
    alg === "RS256"
      ? ({ name: "RSASSA-PKCS1-v1_5" } as const)
      : alg === "ES256"
        ? ({ name: "ECDSA", hash: "SHA-256" } as const)
        : ({ name: "Ed25519" } as const);
  const sig = await crypto.subtle.sign(signParams, privateKey, encoder.encode(signingInput));
  return `${signingInput}.${base64UrlEncodeBytes(new Uint8Array(sig))}`;
}

afterEach(() => {
  clearJwksCache();
});

describe("JWT verification (HS256, RS256, ES256)", () => {
  const nowSec = 1_750_000_000;

  test("verifies valid HS256 JWT and extracts user + claims + expiresAt", async () => {
    const secret = ["hs256", "fixture", "key", "tests"].join("-");
    const token = await signHs256Jwt(
      {
        sub: "user_123",
        email: "alice@example.com",
        name: "Alice",
        picture: "https://cdn.example.com/a.png",
        role: "editor",
        iss: "https://auth.example.com",
        aud: ["durango-live", "other-app"],
        nbf: nowSec - 10,
        exp: nowSec + 3600,
      },
      secret,
    );

    const authConfig: LiveProjectAuthConfig = {
      mode: "hs256",
      issuer: "https://auth.example.com",
      audience: "durango-live",
      allowAnonymous: false,
    };

    const res = await verifyJwt(token, { authConfig, signingSecret: secret }, { nowSec });
    await expect(verifyJwt(token, { authConfig, signingSecret: secret, protectedApp: true }, { nowSec }))
      .rejects.toThrow("managed app identity");
    expect(res.algorithm).toBe("HS256");
    expect(res.user.id).toBe("user_123");
    expect(res.user.email).toBe("alice@example.com");
    expect(res.user.name).toBe("Alice");
    expect(res.user.image).toBe("https://cdn.example.com/a.png");
    expect(res.user.claims?.role).toBe("editor");
    expect(res.expiresAt).toBe((nowSec + 3600) * 1000);
  });

  test("rejects HS256 with wrong secret, expired token, nbf in future, iss/aud mismatch", async () => {
    const secret = "correct-secret";
    const authConfig: LiveProjectAuthConfig = {
      mode: "hs256",
      issuer: "https://issuer.test",
      audience: "live-aud",
      allowAnonymous: false,
    };

    const badSig = await signHs256Jwt(
      { sub: "u1", iss: "https://issuer.test", aud: "live-aud", exp: nowSec + 60 },
      "wrong-secret",
    );
    await expect(verifyJwt(badSig, { authConfig, signingSecret: secret }, { nowSec })).rejects.toThrow(
      /Invalid JWT signature/,
    );

    const expired = await signHs256Jwt(
      { sub: "u1", iss: "https://issuer.test", aud: "live-aud", exp: nowSec - 1 },
      secret,
    );
    await expect(verifyJwt(expired, { authConfig, signingSecret: secret }, { nowSec })).rejects.toThrow(
      /expired/i,
    );

    const futureNbf = await signHs256Jwt(
      { sub: "u1", iss: "https://issuer.test", aud: "live-aud", nbf: nowSec + 30, exp: nowSec + 600 },
      secret,
    );
    await expect(verifyJwt(futureNbf, { authConfig, signingSecret: secret }, { nowSec })).rejects.toThrow(
      /not yet valid/i,
    );

    const wrongIss = await signHs256Jwt(
      { sub: "u1", iss: "https://other.test", aud: "live-aud", exp: nowSec + 60 },
      secret,
    );
    await expect(verifyJwt(wrongIss, { authConfig, signingSecret: secret }, { nowSec })).rejects.toThrow(
      /issuer/i,
    );

    const wrongAud = await signHs256Jwt(
      { sub: "u1", iss: "https://issuer.test", aud: "wrong-aud", exp: nowSec + 60 },
      secret,
    );
    await expect(verifyJwt(wrongAud, { authConfig, signingSecret: secret }, { nowSec })).rejects.toThrow(
      /audience/i,
    );
  });

  test("verifies RS256 via JWKS, caches JWKS, and refreshes on kid rotation miss", async () => {
    const rsa1 = (await crypto.subtle.generateKey(
      {
        name: "RSASSA-PKCS1-v1_5",
        modulusLength: 2048,
        publicExponent: new Uint8Array([1, 0, 1]),
        hash: "SHA-256",
      },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;

    const rsa2 = (await crypto.subtle.generateKey(
      {
        name: "RSASSA-PKCS1-v1_5",
        modulusLength: 2048,
        publicExponent: new Uint8Array([1, 0, 1]),
        hash: "SHA-256",
      },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;

    const jwk1 = { ...(await crypto.subtle.exportKey("jwk", rsa1.publicKey)), kid: "rsa-k1", use: "sig", alg: "RS256" };
    const jwk2 = { ...(await crypto.subtle.exportKey("jwk", rsa2.publicKey)), kid: "rsa-k2", use: "sig", alg: "RS256" };

    let currentKeys = [jwk1];
    let fetchCount = 0;
    const mockFetch = (async function (this: unknown) {
      // Workers rejects global fetch when called as a method of an options object.
      if (this !== undefined && this !== globalThis) throw new TypeError("Illegal invocation");
      fetchCount += 1;
      return Response.json({ keys: currentKeys });
    }) as unknown as typeof fetch;

    const authConfig: LiveProjectAuthConfig = {
      mode: "jwks",
      jwksUrl: "https://idp.example.com/.well-known/jwks.json",
      issuer: "https://idp.example.com",
      audience: "proj-live",
      allowAnonymous: false,
    };

    const token1 = await signAsymmetricJwt(rsa1.privateKey, "RS256", "rsa-k1", {
      sub: "rsa-user-1",
      iss: "https://idp.example.com",
      aud: "proj-live",
      exp: nowSec + 300,
    });

    const verified1 = await verifyJwt(token1, { authConfig, signingSecret: "" }, { nowSec, fetchImpl: mockFetch });
    expect(verified1.algorithm).toBe("RS256");
    expect(verified1.user.id).toBe("rsa-user-1");
    expect(fetchCount).toBe(1);

    // Second call hits cache (no additional JWKS fetch)
    const verified1Again = await verifyJwt(token1, { authConfig, signingSecret: "" }, { nowSec, fetchImpl: mockFetch });
    expect(verified1Again.user.id).toBe("rsa-user-1");
    expect(fetchCount).toBe(1);

    // Key rotation: server publishes rsa-k2, client sends token signed with rsa-k2 -> auto-refreshes JWKS
    currentKeys = [jwk1, jwk2];
    const token2 = await signAsymmetricJwt(rsa2.privateKey, "RS256", "rsa-k2", {
      sub: "rsa-user-2",
      iss: "https://idp.example.com",
      aud: "proj-live",
      exp: nowSec + 300,
    });
    const verified2 = await verifyJwt(token2, { authConfig, signingSecret: "" }, { nowSec, fetchImpl: mockFetch });
    expect(verified2.user.id).toBe("rsa-user-2");
    expect(fetchCount).toBe(2);

    // HS256 token rejected in jwks mode
    const hsToken = await signHs256Jwt({ sub: "attacker", exp: nowSec + 300 }, "some-secret");
    await expect(
      verifyJwt(hsToken, { authConfig, signingSecret: "some-secret" }, { nowSec, fetchImpl: mockFetch }),
    ).rejects.toThrow(/not allowed in jwks mode/i);
  });

  test("verifies ES256 (ECDSA P-256) via JWKS and supports mixed mode", async () => {
    const ecPair = (await crypto.subtle.generateKey(
      { name: "ECDSA", namedCurve: "P-256" },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;

    const ecJwk = { ...(await crypto.subtle.exportKey("jwk", ecPair.publicKey)), kid: "ec-k1", use: "sig", alg: "ES256" };
    const mockFetch = (async () => Response.json({ keys: [ecJwk] })) as unknown as typeof fetch;

    const authConfig: LiveProjectAuthConfig = {
      mode: "mixed",
      jwksUrl: "https://ec-idp.example.com/jwks.json",
      allowAnonymous: false,
    };

    const esToken = await signAsymmetricJwt(ecPair.privateKey, "ES256", "ec-k1", {
      sub: "ec-user-7",
      name: "Elliptic Eve",
      exp: nowSec + 120,
    });
    const resEs = await verifyJwt(esToken, { authConfig, signingSecret: "hs-secret" }, { nowSec, fetchImpl: mockFetch });
    expect(resEs.algorithm).toBe("ES256");
    expect(resEs.user.id).toBe("ec-user-7");
    expect(resEs.user.name).toBe("Elliptic Eve");

    const hsToken = await signHs256Jwt({ sub: "hs-user-9", exp: nowSec + 120 }, "hs-secret");
    const resHs = await verifyJwt(hsToken, { authConfig, signingSecret: "hs-secret" }, { nowSec, fetchImpl: mockFetch });
    expect(resHs.algorithm).toBe("HS256");
    expect(resHs.user.id).toBe("hs-user-9");
  });
});

describe("API key verification, CORS origins, and HMAC webhooks", () => {
  test("verifies API keys by SHA-256 hash and role", async () => {
    const pubRaw = "dl_pk_live_123456";
    const srvRaw = "dl_sec_live_abcdef";
    const admRaw = "dl_adm_live_xyz999";

    const apiKeys: LiveProjectApiKey[] = [
      { id: "k_pub", role: "publishable", keyHash: await sha256Hex(pubRaw) },
      { id: "k_srv", role: "server", keyHash: await sha256Hex(srvRaw) },
      { id: "k_adm", role: "admin", keyHash: await sha256Hex(admRaw) },
    ];

    expect((await verifyApiKey(pubRaw, apiKeys, ["publishable"]))?.id).toBe("k_pub");
    expect(await verifyApiKey(pubRaw, apiKeys, ["server", "admin"])).toBeNull();
    expect((await verifyApiKey(srvRaw, apiKeys, ["server", "admin"]))?.id).toBe("k_srv");
    expect((await verifyApiKey(admRaw, apiKeys, ["server", "admin"]))?.id).toBe("k_adm");
    expect(await verifyApiKey("dl_sec_wrong", apiKeys, ["server", "admin"])).toBeNull();
  });

  test("enforces exact origins, wildcard subdomains, '*', and native no-Origin clients", () => {
    const allowed = ["https://app.example.com", "https://*.preview.example.com", "http://localhost:3000"];

    // Native clients (Expo/iOS/Node/Bun/Rust) omit Origin
    expect(isOriginAllowed(null, allowed)).toBe(true);
    expect(isOriginAllowed(undefined, [])).toBe(true);

    // Exact matches
    expect(isOriginAllowed("https://app.example.com", allowed)).toBe(true);
    expect(isOriginAllowed("http://localhost:3000", allowed)).toBe(true);
    expect(isOriginAllowed("http://localhost:3001", allowed)).toBe(false);
    expect(isOriginAllowed("http://app.example.com", allowed)).toBe(false);

    // Wildcard subdomain matching
    expect(isOriginAllowed("https://pr-42.preview.example.com", allowed)).toBe(true);
    expect(isOriginAllowed("https://a.b.preview.example.com", allowed)).toBe(true);
    expect(isOriginAllowed("https://preview.example.com", allowed)).toBe(false);
    expect(isOriginAllowed("https://evil-preview.example.com", allowed)).toBe(false);
    expect(isOriginAllowed("http://pr-42.preview.example.com", allowed)).toBe(false);

    // Wildcard '*'
    expect(isOriginAllowed("https://anything.dev", ["*"])).toBe(true);
    expect(isOriginAllowed("javascript:alert(1)", ["*"])).toBe(false);
  });

  test("signs and verifies HMAC-SHA256 webhook payloads", async () => {
    const secret = ["whsec", "fixture", "signing", "key"].join("_");
    const body = JSON.stringify({ type: "job.execute", id: "job-1" });
    const ts = 1_750_000_123;

    const signed = await signWebhookPayload(secret, ts, body);
    expect(WEBHOOK_SIGNATURE_HEADER).toBe("X-Andromedus-Signature");
    expect(WEBHOOK_TIMESTAMP_HEADER).toBe("X-Andromedus-Timestamp");
    expect(LEGACY_WEBHOOK_SIGNATURE_HEADER).toBe("X-Durango-Live-Signature");
    expect(LEGACY_WEBHOOK_TIMESTAMP_HEADER).toBe("X-Durango-Live-Timestamp");
    expect(signed.header.startsWith("v1=")).toBe(true);
    expect(signed.timestamp).toBe(String(ts));
    expect(await verifyWebhookSignature(secret, ts, body, signed.header)).toBe(true);
    expect(await verifyWebhookSignature(secret, ts + 1, body, signed.header)).toBe(false);
    expect(await verifyWebhookSignature("wrong-secret", ts, body, signed.header)).toBe(false);
    expect(await verifyWebhookSignature(secret, ts, `${body} `, signed.header)).toBe(false);

    const cors = buildCorsHeaders("https://app.example.com", ["https://app.example.com"]);
    const allowHeaders = cors.get("access-control-allow-headers") ?? "";
    expect(allowHeaders).toContain("X-Andromedus-Key");
    expect(allowHeaders).toContain("X-Andromedus-Publishable-Key");
    expect(allowHeaders).toContain("X-Durango-Live-Key");
    expect(allowHeaders).toContain("X-Durango-Publishable-Key");
  });

  test("JWKS force-refresh cooldown stops unknown-kid fetch amplification and blocks redirects", async () => {
    clearJwksCache();
    let fetchCount = 0;
    let sawRedirectMode: string | undefined;
    const jwksUrl = "https://idp.cooldown.test/.well-known/jwks.json";
    const fakeFetch = (async (_url: string | URL | Request, init?: RequestInit) => {
      fetchCount += 1;
      sawRedirectMode = init?.redirect;
      return new Response(JSON.stringify({ keys: [] }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }) as unknown as typeof fetch;

    const authConfig: LiveProjectAuthConfig = {
      mode: "jwks",
      jwksUrl,
      allowAnonymous: false,
    };

    const makeFakeRs256 = (kid: string) => {
      const b64 = (obj: unknown) =>
        Buffer.from(JSON.stringify(obj)).toString("base64url");
      return `${b64({ alg: "RS256", typ: "JWT", kid })}.${b64({ sub: "u1", exp: 2_000_000_000 })}.AAAA`;
    };

    // 1st unknown kid: initial fetch + 1 rotation refresh (2 fetches total)
    await expect(
      verifyJwt(makeFakeRs256("missing-1"), { authConfig, signingSecret: "" }, { nowSec: 1_750_000_000, fetchImpl: fakeFetch }),
    ).rejects.toThrow();
    expect(fetchCount).toBe(2);
    expect(sawRedirectMode).toBe("manual");

    // 10 more unknown-kid spam attempts within cooldown window trigger ZERO extra HTTP fetches
    for (let i = 0; i < 10; i++) {
      await expect(
        verifyJwt(makeFakeRs256(`spam-${i}`), { authConfig, signingSecret: "" }, { nowSec: 1_750_000_005, fetchImpl: fakeFetch }),
      ).rejects.toThrow();
    }
    expect(fetchCount).toBe(2);
  });

  test("Wave 4: blocks full IPv6 SSRF ranges and hardens JWKS fetches (SSRF, 128 KiB cap, 32 keys, failure cooldown)", async () => {
    clearJwksCache();

    // Full IPv6 SSRF ranges
    const blockedHosts = [
      "::",
      "::1",
      "[::1]",
      "::ffff:127.0.0.1",
      "::ffff:7f00:0001",
      "0:0:0:0:0:ffff:169.254.169.254",
      "64:ff9b::10.0.0.1",
      "64:ff9b:1::1",
      "100::1",
      "2001::1",
      "2002:7f00:0001::1",
      "fc00::1",
      "fd12:3456:789a::1",
      "fe80::1%eth0",
      "fec0::1",
      "ff02::1",
      "not:valid:ipv6:::",
    ];
    for (const h of blockedHosts) {
      expect(isPrivateOrLoopbackHost(h)).toBe(true);
    }
    // Global unicast IPv6 and public IPv4-mapped IPv6 allowed
    expect(isPrivateOrLoopbackHost("2606:4700:4700::1111")).toBe(false);
    expect(isPrivateOrLoopbackHost("::ffff:8.8.8.8")).toBe(false);

    const b64 = (obj: unknown) => Buffer.from(JSON.stringify(obj)).toString("base64url");
    const fakeRsToken = `${b64({ alg: "RS256", typ: "JWT", kid: "k1" })}.${b64({ sub: "u1", exp: 2_000_000_000 })}.AAAA`;

    // JWKS SSRF URL rejected before calling fetchImpl
    let ssrfFetchCalls = 0;
    const ssrfFetch = (async () => {
      ssrfFetchCalls += 1;
      return Response.json({ keys: [] });
    }) as unknown as typeof fetch;
    await expect(
      verifyJwt(
        fakeRsToken,
        { authConfig: { mode: "jwks", jwksUrl: "http://169.254.169.254/latest/meta-data", allowAnonymous: false }, signingSecret: "" },
        { nowSec: 1_750_000_000, fetchImpl: ssrfFetch },
      ),
    ).rejects.toThrow(/cannot target localhost/i);
    await expect(
      verifyJwt(
        fakeRsToken,
        { authConfig: { mode: "jwks", jwksUrl: "http://[64:ff9b::127.0.0.1]/jwks.json", allowAnonymous: false }, signingSecret: "" },
        { nowSec: 1_750_000_000, fetchImpl: ssrfFetch },
      ),
    ).rejects.toThrow(/cannot target localhost/i);
    expect(ssrfFetchCalls).toBe(0);

    // Oversized (> 128 KiB) JWKS response rejected + failure cooldown prevents amplification
    let oversizedCalls = 0;
    const oversizedUrl = "https://big-jwks.example.com/.well-known/jwks.json";
    const oversizedFetch = (async () => {
      oversizedCalls += 1;
      return new Response(JSON.stringify({ keys: [], pad: "x".repeat(150 * 1024) }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }) as unknown as typeof fetch;
    await expect(
      verifyJwt(
        fakeRsToken,
        { authConfig: { mode: "jwks", jwksUrl: oversizedUrl, allowAnonymous: false }, signingSecret: "" },
        { nowSec: 1_750_000_000, fetchImpl: oversizedFetch },
      ),
    ).rejects.toThrow(/exceeds maximum allowed size/i);
    expect(oversizedCalls).toBe(1);

    // Immediate retry hits failure cooldown -> 0 extra fetches
    await expect(
      verifyJwt(
        fakeRsToken,
        { authConfig: { mode: "jwks", jwksUrl: oversizedUrl, allowAnonymous: false }, signingSecret: "" },
        { nowSec: 1_750_000_005, fetchImpl: oversizedFetch },
      ),
    ).rejects.toThrow(/recently failed/i);
    expect(oversizedCalls).toBe(1);

    // Keys beyond 32 are ignored (capped to 32)
    const ecPair = (await crypto.subtle.generateKey(
      { name: "ECDSA", namedCurve: "P-256" },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;
    const realJwk = { ...(await crypto.subtle.exportKey("jwk", ecPair.publicKey)), kid: "key-33", use: "sig", alg: "ES256" };
    const dummyKeys = Array.from({ length: 32 }, (_, idx) => ({ kty: "EC", crv: "P-256", kid: `dummy-${idx}` }));
    const manyKeysFetch = (async () => Response.json({ keys: [...dummyKeys, realJwk] })) as unknown as typeof fetch;
    const esToken33 = await signAsymmetricJwt(ecPair.privateKey, "ES256", "key-33", {
      sub: "u33",
      exp: 2_000_000_000,
    });
    await expect(
      verifyJwt(
        esToken33,
        { authConfig: { mode: "jwks", jwksUrl: "https://many-keys.example.com/jwks.json", allowAnonymous: false }, signingSecret: "" },
        { nowSec: 1_750_000_000, fetchImpl: manyKeysFetch },
      ),
    ).rejects.toThrow(/Invalid JWT signature/i);
  });

  test("Wave 5: guards jwkMatchesAlgorithm against null/non-object JWKs and hashes subarray Uint8Arrays without copying", async () => {
    clearJwksCache();
    const ecPair = (await crypto.subtle.generateKey(
      { name: "ECDSA", namedCurve: "P-256" },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;
    const validJwk = { ...(await crypto.subtle.exportKey("jwk", ecPair.publicKey)), kid: "good-key", use: "sig", alg: "ES256" };
    const malformedJwksFetch = (async () =>
      Response.json({ keys: [null, 42, "not-an-object", [], validJwk] })) as unknown as typeof fetch;

    const token = await signAsymmetricJwt(ecPair.privateKey, "ES256", "good-key", {
      sub: "u_safe",
      exp: 2_000_000_000,
    });
    const verified = await verifyJwt(
      token,
      { authConfig: { mode: "jwks", jwksUrl: "https://malformed-jwks.example.com/jwks.json", allowAnonymous: false }, signingSecret: "" },
      { nowSec: 1_750_000_000, fetchImpl: malformedJwksFetch },
    );
    expect(verified.user.id).toBe("u_safe");

    // Verify sha256HexBytes handles both full buffers and non-zero-offset subarray views accurately
    const { sha256HexBytes } = await import("./auth");
    const full = new TextEncoder().encode("prefix:hello-world:suffix");
    const slice = full.subarray(7, 18); // "hello-world"
    expect(await sha256HexBytes(slice)).toBe(await sha256Hex("hello-world"));
  });
});

test("managed accounts require the project, issuer, short expiry and enabled provider", async () => {
  const signingSecret = crypto.randomUUID();
  const managedSigningSecret = crypto.randomUUID();
  const projectId = crypto.randomUUID();
  const managed = { guest: true, google: true, email: false };
  const config = { projectId, signingSecret, managedSigningSecret, authConfig: { mode: "mixed" as const, managed, allowAnonymous: true } };
  const claims = {
    sub: "amu_" + "a".repeat(40), aud: projectId, iss: "https://andromedus.dev/auth", provider: "guest",
    isAnonymous: true, iat: 1000, exp: 1300,
  };
  const token = await signHs256Jwt(claims, managedSigningSecret);
  const custom = await signHs256Jwt(claims, signingSecret);
  await expect(verifyJwt(custom, config, { nowSec: 1001 })).rejects.toThrow();
  await expect(verifyJwt(custom, { ...config, managedSigningSecret: undefined }, { nowSec: 1001 })).rejects.toThrow();
  const result = await verifyJwt(token, config, { nowSec: 1001 });
  expect(result.user.isAnonymous).toBe(true);
  expect(result.user.provider).toBe("guest");
  for (const provider of ["durango", "github", "apple", "microsoft", "magic", "password", "passkey", "sso"] as const) {
    const jwt = await signHs256Jwt({ ...claims, provider, isAnonymous: false }, managedSigningSecret);
    await expect(verifyJwt(jwt, config, { nowSec: 1001 })).rejects.toThrow();
    const enabled = { ...config, authConfig: { ...config.authConfig, managed: { ...managed, [provider]: true } } };
    expect((await verifyJwt(jwt, enabled, { nowSec: 1001 })).user.provider).toBe(provider);
  }
  for (const provider of ["mfa", "constructor", "__proto__"]) {
    const jwt = await signHs256Jwt({ ...claims, provider, isAnonymous: false }, managedSigningSecret);
    await expect(verifyJwt(jwt, config, { nowSec: 1001 })).rejects.toThrow();
  }
  expect(result.user.id).toBe(claims.sub);
  for (const change of [
    { aud: "foreign" }, { iss: "external" }, { iat: 1032, exp: 1332 }, { exp: 1301 }, { exp: undefined },
    { provider: "email", isAnonymous: false }, { isAnonymous: false }, { sub: "arbitrary" },
  ]) {
    await expect(verifyJwt(await signHs256Jwt({ ...claims, ...change }, managedSigningSecret), config, { nowSec: 1001 })).rejects.toThrow();
  }
  await expect(verifyJwt(token, { ...config, managedSigningSecret: crypto.randomUUID() }, { nowSec: 1001 })).rejects.toThrow();
  // A fresh token from an issuer whose clock runs ahead works immediately.
  for (const ahead of [5, 30]) {
    const early = await signHs256Jwt({ ...claims, iat: 1001 + ahead, exp: 1301 + ahead }, managedSigningSecret);
    expect((await verifyJwt(early, config, { nowSec: 1001 })).user.id).toBe(claims.sub);
  }
  // The tolerance never extends expiry or the maximum lifetime.
  await expect(verifyJwt(token, config, { nowSec: 1300 })).rejects.toThrow("expired");
  const long = await signHs256Jwt({ ...claims, iat: 1006, exp: 1307 }, managedSigningSecret);
  await expect(verifyJwt(long, config, { nowSec: 1001 })).rejects.toThrow();
});

describe("Inline static JWKS & EdDSA (Ed25519) verification", () => {
  const nowSec = 1_750_000_000;

  test("verifies RS256, ES256, and EdDSA locally against inline jwks with zero outbound fetches", async () => {
    const rsaPair = (await crypto.subtle.generateKey(
      {
        name: "RSASSA-PKCS1-v1_5",
        modulusLength: 2048,
        publicExponent: new Uint8Array([1, 0, 1]),
        hash: "SHA-256",
      },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;
    const ecPair = (await crypto.subtle.generateKey(
      { name: "ECDSA", namedCurve: "P-256" },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;
    const edPair = (await crypto.subtle.generateKey(
      { name: "Ed25519" },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;

    const rsaJwk = { ...((await crypto.subtle.exportKey("jwk", rsaPair.publicKey)) as JsonWebKey), kid: "rsa-1", use: "sig", alg: "RS256" };
    const ecJwk = { ...((await crypto.subtle.exportKey("jwk", ecPair.publicKey)) as JsonWebKey), kid: "ec-1", use: "sig", alg: "ES256" };
    const edJwk = { ...((await crypto.subtle.exportKey("jwk", edPair.publicKey)) as JsonWebKey), kid: "ed-1", use: "sig", alg: "EdDSA" };

    let fetchCalls = 0;
    const forbiddenFetch = (async () => {
      fetchCalls += 1;
      throw new Error("Inline JWKS must never trigger outbound HTTP fetches");
    }) as unknown as typeof fetch;

    // Even with a localhost jwksUrl present, inline jwks takes precedence with zero HTTP or SSRF errors.
    const authConfig: LiveProjectAuthConfig = {
      mode: "jwks",
      jwksUrl: "http://127.0.0.1:9999/.well-known/jwks.json",
      jwks: { keys: [rsaJwk, ecJwk, edJwk] },
      issuer: "https://auth.example.org",
      audience: "realtime",
      allowAnonymous: false,
    };

    const rsToken = await signAsymmetricJwt(rsaPair.privateKey, "RS256", "rsa-1", {
      sub: "u_rsa",
      iss: "https://auth.example.org",
      aud: "realtime",
      exp: nowSec + 300,
    });
    const esToken = await signAsymmetricJwt(ecPair.privateKey, "ES256", "ec-1", {
      sub: "u_ec",
      iss: "https://auth.example.org",
      aud: "realtime",
      exp: nowSec + 300,
    });
    const edToken = await signAsymmetricJwt(edPair.privateKey, "EdDSA", "ed-1", {
      sub: "u_ed",
      iss: "https://auth.example.org",
      aud: "realtime",
      topics: ["thread:t1"],
      exp: nowSec + 300,
    });

    const vRs = await verifyJwt(rsToken, { authConfig, signingSecret: "" }, { nowSec, fetchImpl: forbiddenFetch });
    const vEs = await verifyJwt(esToken, { authConfig, signingSecret: "" }, { nowSec, fetchImpl: forbiddenFetch });
    const vEd = await verifyJwt(edToken, { authConfig, signingSecret: "" }, { nowSec, fetchImpl: forbiddenFetch });

    expect(vRs.algorithm).toBe("RS256");
    expect(vRs.user.id).toBe("u_rsa");
    expect(vEs.algorithm).toBe("ES256");
    expect(vEs.user.id).toBe("u_ec");
    expect(vEd.algorithm).toBe("EdDSA");
    expect(vEd.user.id).toBe("u_ed");
    expect(vEd.user.claims?.topics).toEqual(["thread:t1"]);
    expect(fetchCalls).toBe(0);

    // Unknown kid or wrong key fails without any outbound fetch
    const otherEd = (await crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
    const unknownKidToken = await signAsymmetricJwt(edPair.privateKey, "EdDSA", "missing-kid", {
      sub: "u_ed",
      iss: "https://auth.example.org",
      aud: "realtime",
      exp: nowSec + 300,
    });
    const wrongSigToken = await signAsymmetricJwt(otherEd.privateKey, "EdDSA", "ed-1", {
      sub: "u_ed",
      iss: "https://auth.example.org",
      aud: "realtime",
      exp: nowSec + 300,
    });
    await expect(
      verifyJwt(unknownKidToken, { authConfig, signingSecret: "" }, { nowSec, fetchImpl: forbiddenFetch }),
    ).rejects.toThrow(/Invalid JWT signature/);
    await expect(
      verifyJwt(wrongSigToken, { authConfig, signingSecret: "" }, { nowSec, fetchImpl: forbiddenFetch }),
    ).rejects.toThrow(/Invalid JWT signature/);
    expect(fetchCalls).toBe(0);

    // Mixed mode accepts both inline EdDSA and HS256 with zero fetches
    const mixedConfig: LiveProjectAuthConfig = {
      mode: "mixed",
      jwks: { keys: [edJwk] },
      allowAnonymous: false,
    };
    const edMixed = await signAsymmetricJwt(edPair.privateKey, "EdDSA", "ed-1", { sub: "u_mixed_ed", exp: nowSec + 60 });
    const hsMixed = await signHs256Jwt({ sub: "u_mixed_hs", exp: nowSec + 60 }, "mixed-secret");
    expect((await verifyJwt(edMixed, { authConfig: mixedConfig, signingSecret: "mixed-secret" }, { nowSec, fetchImpl: forbiddenFetch })).algorithm).toBe("EdDSA");
    expect((await verifyJwt(hsMixed, { authConfig: mixedConfig, signingSecret: "mixed-secret" }, { nowSec, fetchImpl: forbiddenFetch })).algorithm).toBe("HS256");
    expect(fetchCalls).toBe(0);

    // Remote jwksUrl also verifies EdDSA when inline jwks is absent
    let remoteCalls = 0;
    const remoteFetch = (async () => {
      remoteCalls += 1;
      return Response.json({ keys: [edJwk] });
    }) as unknown as typeof fetch;
    const remoteConfig: LiveProjectAuthConfig = {
      mode: "jwks",
      jwksUrl: "https://ed-idp.example.com/.well-known/jwks.json",
      allowAnonymous: false,
    };
    const remoteVerified = await verifyJwt(edMixed, { authConfig: remoteConfig, signingSecret: "" }, { nowSec, fetchImpl: remoteFetch });
    expect(remoteVerified.algorithm).toBe("EdDSA");
    expect(remoteVerified.user.id).toBe("u_mixed_ed");
    expect(remoteCalls).toBe(1);
  });
});

describe("serializeCachePrincipal", () => {
  test("returns empty string for null, strips volatile JWT claims without mutating input, and canonicalizes claim key ordering", () => {
    expect(serializeCachePrincipal(null)).toBe("");

    const claimsA = {
      jti: "tok_1",
      exp: 1_900_000_000,
      role: "admin",
      meta: { z: 1, a: 2 },
      iat: 1_899_999_000,
      nbf: 1_899_999_000,
      org: "acme",
    };
    const userA = {
      id: "user_1",
      email: "a@example.com",
      name: "Alice",
      claims: claimsA,
    };
    const userARefreshed = {
      id: "user_1",
      name: "Alice",
      email: "a@example.com",
      claims: {
        org: "acme",
        meta: { a: 2, z: 1 },
        role: "admin",
        iat: 1_900_005_000,
        exp: 1_900_006_000,
        nbf: 1_900_005_000,
        jti: "tok_2",
      },
    };
    const userB = {
      id: "user_1",
      email: "a@example.com",
      name: "Alice",
      claims: { org: "other", role: "admin", meta: { a: 2, z: 1 } },
    };

    const keyA = serializeCachePrincipal(userA);
    const keyARefreshed = serializeCachePrincipal(userARefreshed);
    const keyB = serializeCachePrincipal(userB);

    expect(keyA).toBe(keyARefreshed);
    expect(keyA).not.toBe(keyB);
    expect(keyA).not.toContain('"iat"');
    expect(keyA).not.toContain('"exp"');
    expect(keyA).not.toContain('"nbf"');
    expect(keyA).not.toContain('"jti"');

    // Original user and claims objects must NOT be mutated
    expect(userA.claims).toBe(claimsA);
    expect(userA.claims.iat).toBe(1_899_999_000);
    expect(userA.claims.exp).toBe(1_900_000_000);
    expect(userA.claims.nbf).toBe(1_899_999_000);
    expect(userA.claims.jti).toBe("tok_1");
  });
});
