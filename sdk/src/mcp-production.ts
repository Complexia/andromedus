import { diagnosticsReport } from "./diagnostics.js";
import { ID, ORIGIN, SLUG, CONTROL } from "./launch-auth.js";

type Result = Record<string, unknown>;
type Tool = {
  name: string;
  description: string;
  build: boolean;
  args: Record<string, RegExp>;
  production: true;
  argv: string[];
};
function tool(
  name: string,
  description: string,
  argv: string[],
  build = false,
  args: Record<string, RegExp> = {},
): Tool {
  return { name, description, argv, build, args, production: true };
}

export const productionTools = [
  tool("diagnose_production", "Read the last 50 default-hub execution summaries and project cost forecast. No user data or raw messages.", ["diagnostics","--production"]),
  tool("plan_launch", "Inspect local access settings and whether owner approval is needed. No upload.", [
    "launch",
    "--plan",
  ]),
  tool(
    "request_owner_approval",
    "Ask the owner to approve creation of a hosted project. Return the URL and code for the owner. Does not deploy.",
    ["launch", "--approval-only", "--device"],
    true,
  ),
  tool(
    "get_launch_status",
    "Check approval and save the device-bound grant in the OS credential store when approved.",
    ["launch", "--status"],
    true,
  ),
  tool(
    "deploy_application",
    "Run tests and publish this trusted directory to the approved production project. Only when explicitly requested.",
    ["deploy", "--production"],
    true,
  ),
  tool("inspect_production", "Inspect release pairing, app access, auth providers and limits.", [
    "inspect",
    "--production",
  ]),
  tool(
    "verify_deployment",
    "Verify the hosted frontend, authentication settings, schema and release pairing. Reports checks requiring real identities.",
    ["verify", "--production"],
  ),
  tool("inspect_costs", "Get plan, monthly price in cents and event allowance.", ["costs"]),
  tool("list_releases", "Get active and previous paired release IDs and rollback compatibility.", ["releases"]),
  tool(
    "rollback_release",
    "Revert a compatible pair after explicit approval. Supply the current backend release UUID.",
    ["rollback", "--confirm"],
    true,
    { release: ID },
  ),
];

export async function productionCall(
  name: string,
  args: Record<string, string>,
  run: (argv: string[]) => Promise<Result>,
) {
  const selected = productionTools.find((t) => t.name === name)!;
  const data = await run([...selected.argv, ...(args.release ? [args.release] : [])]);
  const out: Result = { ok: data.ok === true };
  if (name === "diagnose_production" && !data.code) {
    const report = diagnosticsReport(data);
    return { ...report, ok: report.ok && data.ok === true };
  }
  const select = (k: string, re: RegExp) => {
    const v = data[k];
    if (typeof v === "string" && re.test(v)) out[k] = v;
  };
  select("code", /^[A-Z_]{1,64}$/);
  if (!out.ok) {
    const advice = new Map([
      ["PREFLIGHT_FAILED", "Run production-check locally, then inspect schema check and codegen --check."],
      ["RELEASE_UNCONFIRMED", "Check list_releases and verify_deployment before retrying. Activation may have succeeded."],
      ["VERIFICATION_FAILED", "Compare active releases. Inspect recent executions with diagnose_production."],
      ["ACCESS_MISMATCH", "Compare approved providers and access to the manifest. Never weaken access to make a deploy pass."],
      ["AUTH_REQUIRED", "Ask the owner to renew the project link."],
      ["UNLINKED", "Link this checkout to the intended project with owner approval."],
    ]);
    out.next = advice.get(String(out.code)) ?? "Check the project link, active release and handoff before retrying.";
  }
  select("status", /^(approved|pending)$/);
  select("project", SLUG);
  select("access", /^(public|private|organization|admin|custom)$/);
  select("url", ORIGIN);
  if (data.status === "pending") {
    const url = data.verificationUrl;
    if (
      typeof url === "string" &&
      url.startsWith(CONTROL + "/launch/") &&
      ID.test(url.slice((CONTROL + "/launch/").length))
    )
      out.verificationUrl = url;
    select("userCode", /^[A-F0-9]{4}-[A-F0-9]{4}$/);
    if (typeof data.expiresAt === "string" && Number.isFinite(Date.parse(data.expiresAt)))
      out.expiresAt = new Date(data.expiresAt).toISOString();
  }
  for (const k of ["release", "previous", "backendRelease", "previousBackendRelease"]) select(k, ID);
  for (const k of ["canRollback", "linked", "approvalRequired", "activated", "hosting"])
    if (typeof data[k] === "boolean") out[k] = data[k];
  for (const k of ["tableCount", "handlerCount", "schemaVersion"])
    if (Number.isSafeInteger(data[k])) out[k] = data[k];
  if (Array.isArray(data.providers))
    out.providers = data.providers.filter((v) => ["email", "google", "durango", "guest"].includes(v));
  if (Array.isArray(data.pending))
    out.pending = data.pending.filter((v) =>
      [
        "real_sign_in",
        "anonymous_denial",
        "account_isolation",
        "realtime_updates",
        "storage_permissions",
      ].includes(v),
    );
  if (data.checks && typeof data.checks === "object")
    out.checks = Object.fromEntries(
      Object.entries(data.checks).filter(
        ([k, v]) =>
          [
            "paired",
            "origin",
            "schema",
            "tables",
            "handlers",
            "active",
            "frontend",
            "authentication",
            "anonymousDenied",
          ].includes(k) && typeof v === "boolean",
      ),
    );
  if (data.costs && typeof data.costs === "object") {
    const { plan, monthlyCents, monthlyEvents } = data.costs as Result;
    out.costs = {
      plan: typeof plan === "string" && /^[a-z0-9-]{1,32}$/.test(plan) ? plan : undefined,
      monthlyCents: Number.isSafeInteger(monthlyCents) ? monthlyCents : undefined,
      monthlyEvents: Number.isSafeInteger(monthlyEvents) ? monthlyEvents : undefined,
    };
  }
  return out;
}
