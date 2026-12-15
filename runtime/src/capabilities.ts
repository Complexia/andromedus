import { sendToAccount } from "./provider-accounts";
import type { LiveSql } from "./hub-core";
import { LiveError } from "./types";

export interface Grant {
  project: string;
  release: string;
  payer: string;
  path: string;
  models: string[];
  email: boolean;
  dailyCents: number;
  subjectCents: number;
  maxCents: number;
}

export interface CapabilityRequest {
  project: string;
  release: string;
  path: string;
  subject: string | null;
  operation: "ai" | "email";
  input: Record<string, unknown>;
}

// Trusted adapter must enforce the per-call maximum, idempotency, recipient
// policy and actual billing. Never pass service credentials to an isolate.
export function provider(env: {
  LIVE_GRANTS?: string;
  LIVE_PROVIDER?: Fetcher;
  LIVE_PROVIDER_ACCOUNTS?: string;
}) {
  return async (sql: LiveSql, request: CapabilityRequest, now: number) => {
    const grants: Grant[] = JSON.parse(env.LIVE_GRANTS ?? "[]");
    const grant = grants.find(
      (g) => g.project === request.project && g.release === request.release && g.path === request.path,
    );
    const { input, operation, subject } = request;
    const fields = operation === "ai" ? ["model", "prompt"] : ["to", "subject", "text"];
    if (
      (!env.LIVE_PROVIDER && !env.LIVE_PROVIDER_ACCOUNTS) ||
      !grant?.payer ||
      ![grant.maxCents, grant.dailyCents, grant.subjectCents].every(
        (x) => Number.isSafeInteger(x) && x > 0,
      ) ||
      (operation === "ai"
        ? !Array.isArray(grant.models) || !grant.models.includes(String(input.model))
        : grant.email !== true) ||
      ![...fields, "idempotencyKey"].every((k) => typeof input[k] === "string" && input[k].length > 0) ||
      Object.keys(input).some((k) => k !== "idempotencyKey" && !fields.includes(k)) ||
      JSON.stringify(input).length > 16384
    )
      throw new LiveError("forbidden", "Capability unavailable.");
    const day = Math.floor(now / (24 * 60 * 60 * 1000));
    sql.transactionSync!(() => {
      for (const [key, limit] of [
        ["total", grant.dailyCents],
        [JSON.stringify([subject]), grant.subjectCents],
      ] as const) {
        const row = sql.exec<{ day: number; cents: number }>(
          "SELECT day,cents FROM _live_fn_spend WHERE subject=?",
          key,
        )[0];
        const cents = (row && row.day >= day ? row.cents : 0) + grant.maxCents;
        if (cents > limit) throw new LiveError("limit_exceeded", "Capability budget exhausted.");
        sql.exec(
          "INSERT OR REPLACE INTO _live_fn_spend VALUES (?,?,?)",
          key,
          Math.max(row?.day ?? day, day),
          cents,
        );
      }
      sql.exec(
        "DELETE FROM _live_fn_spend WHERE rowid IN (SELECT rowid FROM _live_fn_spend WHERE day < ? LIMIT 10)",
        day,
      );
    });
    if (!env.LIVE_PROVIDER)
      return sendToAccount(env.LIVE_PROVIDER_ACCOUNTS!, request, grant.payer, grant.maxCents);
    const response = await env.LIVE_PROVIDER.fetch("https://provider.invalid/" + operation, {
      method: "POST",
      redirect: "manual",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ ...request, payer: grant.payer, maxCents: grant.maxCents }),
      signal: AbortSignal.timeout(4000),
    });
    if (!response.ok) throw new Error("Provider rejected request.");
    const result = await response.json<{ value: string }>();
    if (typeof result.value !== "string" || result.value.length > 32768)
      throw new Error("Invalid provider response.");
    return result.value;
  };
}
