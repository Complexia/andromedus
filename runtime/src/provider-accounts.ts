import type { CapabilityRequest } from "./capabilities";

// Operators must use capped project credentials. The configured upper bound
// includes the maximum supported prompt, output and any provider overhead.
interface Account {
  project: string;
  payer: string;
  durango?: { key: string; model: string; ceilingCents: number };
  futuremail?: { key: string; from: string; recipients: string[]; ceilingCents: number };
}

let cachedAccountsRaw: string | undefined;
let cachedAccountsParsed: Account[] = [];

function parseAccounts(raw: string): Account[] {
  if (raw === cachedAccountsRaw) return cachedAccountsParsed;
  const parsed = JSON.parse(raw) as Account[];
  cachedAccountsRaw = raw;
  cachedAccountsParsed = parsed;
  return parsed;
}

export async function sendToAccount(
  accounts: string,
  request: CapabilityRequest,
  payer: string,
  reserved: number,
  send: typeof fetch = fetch,
) {
  const { project, operation, input, path } = request;
  const account = parseAccounts(accounts).find((a) => a.project === project && a.payer === payer);
  const ai = operation === "ai";
  const config = ai ? account?.durango : account?.futuremail;
  if (
    !config?.key ||
    !Number.isSafeInteger(config.ceilingCents) ||
    config.ceilingCents < 1 ||
    config.ceilingCents > reserved ||
    (ai
      ? account?.durango?.model !== input.model
      : !Array.isArray(account?.futuremail?.recipients) ||
        !account.futuremail.recipients.includes(String(input.to)) ||
        !account.futuremail.from ||
        /[\r\n,;]/.test(String(input.to)) ||
        /[\r\n]/.test(String(input.subject)))
  ) {
    throw new Error("No eligible provider account.");
  }
  // Stable across releases. User input must never become a raw HTTP header.
  const digest = await crypto.subtle.digest(
    "SHA-256",
    new TextEncoder().encode(
      JSON.stringify([project, payer, path, operation, request.subject, input.idempotencyKey]),
    ),
  );
  const response = await send(
    ai ? "https://durango.sh/api/v1/chat/completions" : "https://api.futuremail.dev/v1/emails",
    {
      method: "POST",
      redirect: "error",
      signal: AbortSignal.timeout(4000),
      headers: {
        "content-type": "application/json",
        authorization: "Bearer " + config.key,
        "idempotency-key": Array.from(new Uint8Array(digest), (x) => x.toString(16).padStart(2, "0")).join(
          "",
        ),
      },
      body: JSON.stringify(
        ai
          ? { model: input.model, messages: [{ role: "user", content: input.prompt }], max_tokens: 512 }
          : { from: account!.futuremail!.from, to: input.to, subject: input.subject, text: input.text },
      ),
    },
  );
  if (!response.ok) throw new Error("Provider rejected request.");
  const body = await response.json<{ id?: string; choices?: { message?: { content?: string } }[] }>();
  const value = ai ? body.choices?.[0]?.message?.content : body.id;
  if (typeof value !== "string" || value.length > 32768) throw new Error("Invalid provider response.");
  return value;
}
