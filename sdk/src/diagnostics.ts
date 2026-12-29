import type { CliIo } from "./cli.js";
import { control, scopedSession, LaunchError, type Mode, SLUG } from "./launch-auth.js";

type Row = Record<string, unknown>;
const object = (v: unknown): v is Row => !!v && typeof v === "object" && !Array.isArray(v);
const number = (v: unknown) => (typeof v === "number" && Number.isFinite(v) && v >= 0 ? v : null);
const kinds = ["query", "mutation", "action", "queue", "workflow", "httpRouter", "other"];
const alerts = ["none", "paused", "reached", "near", "projected"];
const advice = {
  denied: "Check the provider, origin, membership and ownership rules. Reproduce with two test accounts.",
  invalid: "Compare argument validators and generated clients with the active release.",
  conflict: "Read the current revision before retrying a conflicting write.",
  capacity: "Inspect the operations limit, account balance and request rate before retrying.",
  server:
    "Inspect the failed execution ID in the console. Compare recent releases and verify the active pair before rollback.",
  slow: "Review rows read and indexes for slow calls. Reproduce on representative data.",
  limit: "Review the project operations limit and recurring work. Retained storage is billed separately.",
  missing: "Some telemetry is unavailable. Check project activity and the owner grant.",
};

// This allowlist runs at both CLI and MCP boundaries. Treat returned objects
// as untrusted. Never return free-form errors, details, targets or user IDs.
export function diagnosticsReport(data: Row) {
  const f = object(data.forecast) ? data.forecast : null;
  const forecast =
    f && alerts.includes(String(f.alert)) && typeof f.alert === "string"
      ? {
          alert: f.alert,
          asOf: number(f.asOf),
          periodStart: number(f.periodStart),
          periodEnd: number(f.periodEnd),
          operationCents: number(f.operationCents),
          storageCents: number(f.storageCents),
          limitCents: number(f.limitCents),
          projectedOperations: number(f.projectedOperations),
          projectedStorage: number(f.projectedStorage),
        }
      : null;
  const logs = Array.isArray(data.logs)
    ? data.logs
        .slice(0, 50)
        .filter(object)
        .map((entry) => ({
          id: number(entry.id),
          ts: number(entry.ts),
          durationMs: number(entry.durationMs),
          ok: entry.ok === true,
          status: number(entry.status),
          kind: typeof entry.kind === "string" && kinds.includes(entry.kind) ? entry.kind : "other",
        }))
    : null;
  const issues = new Set<keyof typeof advice>();
  if (!logs || !forecast) issues.add("missing");
  if (forecast && forecast.alert !== "none") issues.add("limit");
  for (const call of logs ?? []) {
    if ((call.durationMs ?? 0) >= 1000) issues.add("slow");
    if (call.ok) continue;
    const s = call.status ?? 0;
    issues.add(
      s === 401 || s === 403
        ? "denied"
        : s === 409
          ? "conflict"
          : s === 429
            ? "capacity"
            : s >= 400 && s < 500
              ? "invalid"
              : "server",
    );
  }
  return {
    ok: logs !== null && forecast !== null,
    project: typeof data.project === "string" && SLUG.test(data.project) ? data.project : undefined,
    forecast,
    logs,
    failed: logs?.filter((l) => !l.ok).length ?? null,
    suggestions: [...issues].map((k) => advice[k]),
  };
}

export async function diagnostics(io: CliIo, mode: Mode) {
  try {
    const { session, token } = await scopedSession(io, mode);
    const data = await control(io, "diagnostics", {}, token);
    if (data.projectId !== session.projectId)
      throw new LaunchError("WRONG_TARGET", "Unexpected telemetry project.");
    const report = diagnosticsReport({ ...data, project: session.project });
    io.stdout(JSON.stringify(report, null, 2));
    return report.ok ? 0 : 1;
  } catch (error) {
    const code = error instanceof LaunchError ? error.code : "DIAGNOSTICS_FAILED";
    io.stdout(
      JSON.stringify({ ok: false, code, next: "Use an active developer link, not a CI deployment grant." }),
    );
    return 1;
  }
}
