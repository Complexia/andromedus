import { AppError } from "./functions.js";

/** Public, scoped proof of a signed-in player's temporary verification key. */
export type DirectGrant = { actor: string; publicKey: string; expiresAt: number; proof: string };
export type SignedSlot = { slot: number; entry?: [string, unknown[]]; until?: number };

export interface SessionBridge {
  digest?(claim: string): string;
  subtle?: SubtleCrypto;
  grant?(path: string, publicKey: string): Promise<DirectGrant>;
  verify?(grants: (DirectGrant | null)[]): Promise<{
    valid: boolean[]; now: number; projectId: string; path: string; hub: string;
  }>;
  collect?(group: string, waitMs: number, slots: SignedSlot[]): Promise<void>;
  read(room: string, expectedHub: string, receipt?: boolean | "batch"): Promise<{
    path: string; now: number; hub: string; data: string | null;
    rows?: Record<string, unknown>[];
    slot?: [string, unknown[]] | null;
  }>;
  write(data: string | null, until: number, waitMs?: number): Promise<void>;
}

const encoder = new TextEncoder();
export const serialize = (value: unknown, max: number) => {
  const data = JSON.stringify(value, (_, x) => {
    if (
      (typeof x === "number" && !Number.isFinite(x)) ||
      ["undefined", "function", "symbol", "bigint"].includes(typeof x)
    )
      throw new AppError("Expected JSON session data");
    return x;
  });
  const bytes = encoder.encode(data).length;
  if (bytes > max)
    throw new AppError("Session payload too large", { code: "payload_too_large" });
  return { data, bytes };
};
export const encode = (value: unknown, max: number) => serialize(value, max).data;
