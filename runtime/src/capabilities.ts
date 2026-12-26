import { payerName, type Reservation } from "./payer-budget";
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
  payerDailyCents?: number;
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

let cachedGrantsRaw: string | undefined;
let cachedGrantsParsed: Grant[] = [];

function parseGrants(raw: string | undefined): Grant[] {
  const source = raw ?? "[]";
  if (source === cachedGrantsRaw) return cachedGrantsParsed;
  const parsed = JSON.parse(source) as Grant[];
  cachedGrantsRaw = source;
  cachedGrantsParsed = parsed;
  return parsed;
}

// Trusted adapter must enforce the per-call maximum, idempotency, recipient
// policy and actual billing. Never pass service credentials to an isolate.
export function provider(env: {
  LIVE_HUB: DurableObjectNamespace;
  LIVE_GRANTS?: string;
  LIVE_PROVIDER?: Fetcher;
  LIVE_PROVIDER_ACCOUNTS?: string;
}) {
  return async (
    sql: LiveSql,
    request: CapabilityRequest,
    now: number,
    report?: (reserved: number, charged?: number) => void,
  ) => {
    const grants: Grant[] = parseGrants(env.LIVE_GRANTS);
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
    const limit = grant.payerDailyCents ?? grant.dailyCents;
    if (
      typeof grant.payer !== "string" ||
      !Number.isSafeInteger(limit) ||
      limit <= 0 ||
      grants.some(
        (g) =>
          (g.project === grant.project &&
            (g.dailyCents !== grant.dailyCents || g.subjectCents !== grant.subjectCents)) ||
          (g.payer === grant.payer &&
            ((g.payerDailyCents ?? g.dailyCents) !== limit ||
              (g.project !== grant.project && (!g.payerDailyCents || !grant.payerDailyCents)))),
      )
    )
      throw new LiveError("forbidden", "Inconsistent capability budgets.");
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
    function credit(cents: number) {
      if (cents)
        sql.exec(
          "UPDATE _live_fn_spend SET cents=cents-? WHERE day=? AND subject IN (?,?)",
          cents,
          day,
          "total",
          JSON.stringify([subject]),
        );
    }
    const account = env.LIVE_HUB.get(env.LIVE_HUB.idFromName(payerName(grant.payer))) as unknown as {
      providerBudget(request: Reservation): Promise<boolean>;
    };
    const reservation: Reservation = {
      payer: grant.payer,
      day,
      limit,
      maximum: grant.maxCents,
      id: crypto.randomUUID(),
      project: grant.project,
      projectLimit: grant.dailyCents,
      subject: JSON.stringify([subject]),
      subjectLimit: grant.subjectCents,
    };
    if (!(await account.providerBudget(reservation))) {
      credit(grant.maxCents);
      throw new LiveError("limit_exceeded", "Payer budget exhausted.");
    }
    report?.(grant.maxCents);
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
    const result = await response.json<{ value: string; chargedCents?: number }>();
    if (typeof result.value !== "string" || result.value.length > 32768)
      throw new Error("Invalid provider response.");
    const charged = result.chargedCents;
    if (charged !== undefined) {
      if (!Number.isSafeInteger(charged) || charged < 0 || charged > grant.maxCents)
        throw new Error("Invalid provider charge.");
      report?.(0, charged);
      try {
        if (await account.providerBudget({ ...reservation, charged })) credit(grant.maxCents - charged);
      } catch {
        // A missing refund must not trigger another outbound effect.
        console.warn("Provider allowance reconciliation incomplete.");
      }
    }
    return result.value;
  };
}
