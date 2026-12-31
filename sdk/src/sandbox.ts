import { createHash } from "node:crypto";
import type { CloudSandboxProject, CloudSandboxCredentials, CloudSandboxClaim, CloudSandboxRecord } from "./cli.js";
import type { StarterAuth } from "./starter.js";
import type { FetchLike } from "./server.js";

interface SandboxPowChallenge {
  algorithm?: string;
  token?: string;
  prefix?: string;
  difficulty?: number;
  expiresAt?: string;
}

const MAX_CLI_POW_DIFFICULTY = 24;
const MAX_CLI_POW_ITERATIONS = 25_000_000;

function countLeadingZeroBits(bytes: Uint8Array): number {
  let bits = 0;
  for (let i = 0; i < bytes.length; i += 1) {
    const b = bytes[i]!;
    if (b === 0) {
      bits += 8;
    } else {
      bits += Math.clz32(b) - 24;
      break;
    }
  }
  return bits;
}

export function solveSandboxPowChallenge(prefix: string, difficulty: number): string {
  if (!prefix || !Number.isInteger(difficulty) || difficulty < 1 || difficulty > MAX_CLI_POW_DIFFICULTY) {
    throw new Error(`Unsupported proof-of-work difficulty (${String(difficulty)}).`);
  }
  for (let n = 0; n < MAX_CLI_POW_ITERATIONS; n += 1) {
    const nonce = n.toString(36);
    const digest = createHash("sha256").update(`${prefix}:${nonce}`, "utf8").digest();
    if (countLeadingZeroBits(digest) >= difficulty) {
      return nonce;
    }
  }
  throw new Error(`Failed to solve sandbox proof-of-work challenge (difficulty ${difficulty}).`);
}

export const LIVE_LOCATION_HINTS = ["wnam", "enam", "sam", "weur", "eeur", "apac", "apac-ne", "apac-se", "oc", "afr", "me"] as const;
export type LiveLocationHint = (typeof LIVE_LOCATION_HINTS)[number];

export function parseLocationHint(raw: unknown): LiveLocationHint | undefined {
  if (raw === undefined || raw === false || raw === null || raw === "") return undefined;
  if (typeof raw === "string") {
    const normalized = raw.trim().toLowerCase();
    if ((LIVE_LOCATION_HINTS as readonly string[]).includes(normalized)) {
      return normalized as LiveLocationHint;
    }
  }
  throw new Error(`Invalid --region "${String(raw)}". Expected one of: ${LIVE_LOCATION_HINTS.join(", ")}.`);
}

export async function provisionCloudSandbox(
  controlUrl: string,
  sandboxName: string,
  fetchFn: FetchLike,
  auth?: StarterAuth | "durango",
  origin?: string,
  previewToken?: string,
  fallbackPass?: () => string | undefined,
  locationHint?: LiveLocationHint,
): Promise<CloudSandboxRecord> {
  type SandboxProvisionResponse = {
    project?: CloudSandboxProject;
    credentials?: CloudSandboxCredentials;
    claim?: CloudSandboxClaim;
    limits?: Record<string, unknown>;
    challenge?: SandboxPowChallenge;
    code?: string;
    error?: string;
    message?: string;
  };

  if (previewToken && controlUrl !== "https://andromedus.dev")
    throw new Error("Preview credentials require the official Andromedus origin.");
  let powProof: { token: string; nonce: string } | undefined;

  for (let attempt = 0; attempt < 3; attempt += 1) {
    const res = await fetchFn(`${controlUrl}/api/live/sandbox`, {
      method: "POST",
      redirect: "error",
      signal: AbortSignal.timeout(30000),
      headers: {
        "Content-Type": "application/json",
        Accept: "application/json",
        ...(previewToken && { Authorization: "Bearer " + previewToken }),
      },
      body: JSON.stringify({
        name: sandboxName, pow: powProof, origin,
        ...(locationHint ? { locationHint } : {}),
        ...(auth === "durango" && { appAuth: true }),
        ...((auth === "managed" || auth === "guest") && { managedAuth: auth }),
      }),
    });

    const parsed: SandboxProvisionResponse | null = await res.json().catch(() => null);

    if (
      res.status === 428 &&
      attempt < 2 &&
      parsed?.challenge &&
      parsed.challenge.algorithm === "sha256" &&
      typeof parsed.challenge.token === "string" &&
      typeof parsed.challenge.prefix === "string" &&
      typeof parsed.challenge.difficulty === "number"
    ) {
      const nonce = solveSandboxPowChallenge(parsed.challenge.prefix, parsed.challenge.difficulty);
      powProof = { token: parsed.challenge.token, nonce };
      continue;
    }

    // Expired developer sign-ins must not break the account-free flow.
    // Never fall back on quota, network, policy or upload failures.
    if (res.status === 401 && previewToken && attempt === 0) {
      previewToken = fallbackPass?.();
      continue;
    }
    if (!res.ok || !parsed?.project || !parsed?.credentials || !parsed?.claim) {
      const detail = parsed?.message ?? parsed?.error ?? `HTTP ${res.status}`;
      throw new Error(`Failed to provision cloud sandbox at ${controlUrl}/api/live/sandbox: ${detail}`);
    }

    return {
      controlUrl,
      status: "claimable",
      project: parsed.project,
      credentials: parsed.credentials,
      claim: parsed.claim,
      limits: parsed.limits,
      createdAt: new Date().toISOString(),
    };
  }

  throw new Error(`Failed to provision cloud sandbox at ${controlUrl}/api/live/sandbox: proof-of-work verification failed.`);
}
