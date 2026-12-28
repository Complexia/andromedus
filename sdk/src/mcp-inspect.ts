import { detectProject } from "./project.js";
import type { LocalSession } from "./mcp-local.js";
import {
  diagnostics,
  execution,
  inventory,
  metrics,
  schemaInfo,
} from "./studio-data.js";

type Json = Record<string, unknown>;

function projectInfo(cwd: string) {
  const {
    frameworks,
    manager,
    workspace,
    typescript,
    db,
    auth,
    installed,
    backend,
    access,
    authMode,
  } = detectProject(cwd);
  return {
    frameworks,
    manager,
    workspace,
    typescript,
    db,
    auth,
    installed,
    backend,
    access: ["organization", "private", "public", "admin"].includes(access)
      ? access
      : null,
    authMode: ["managed", "guest", "none"].includes(authMode) ? authMode : null,
  };
}

function verification({ ok, checks, findings }: Json) {
  if (
    typeof ok !== "boolean" ||
    !Array.isArray(checks) ||
    !Array.isArray(findings)
  )
    throw new Error();
  return {
    ok,
    checks: checks
      .filter(
        (c) =>
          typeof c?.id === "string" &&
          /^[A-Za-z]{1,40}$/.test(c.id) &&
          ["passed", "failed", "skipped"].includes(c.status),
      )
      .map(({ id, status }) => ({ id, status })),
    findings: findings
      .filter(
        (f) =>
          typeof f?.code === "string" &&
          /^[A-Z_]{1,48}$/.test(f.code) &&
          ["error", "warning"].includes(f.severity),
      )
      .slice(0, 100)
      .map(({ code, severity }) => ({ code, severity })),
  };
}

export async function inspectLocal(
  name: string,
  args: Json,
  local: LocalSession,
  verify: () => Promise<Json>,
) {
  if (name === "inspect_project") return projectInfo(local.directory);
  if (name === "verify_application") return verification(await verify());
  const conn = local.connection();
  const { server } = conn;
  switch (name) {
    case "get_schema":
      return schemaInfo(server);
    case "list_functions":
      return inventory(server);
    case "diagnose_local":
      return diagnostics(server);
    case "inspect_usage":
      return metrics(server);
    case "get_local_errors":
      return {
        logs: (await server.fn.logs({ limit: 20, status: "error" })).map(
          execution,
        ),
      };
    case "explain_failure": {
      const log = (await server.fn.logs({ limit: 500, status: "error" })).find(
        (item) => item.id === args.id,
      );
      return { found: !!log, failure: log ? execution(log) : undefined };
    }
    case "inspect_permissions": {
      const { access, authMode } = projectInfo(local.directory);
      const { functions } = await inventory(server);
      return {
        access,
        authMode,
        publicFunctions: functions
          .filter((f) => f.visibility === "public")
          .map((f) => f.path),
        internalFunctions: functions
          .filter((f) => f.visibility === "internal")
          .map((f) => f.path),
        handlerPermissionsVerified: false,
      };
    }
    case "run_query":
    case "run_mutation": {
      const kind = name === "run_query" ? "query" : "mutation";
      const { functions } = await inventory(server);
      if (
        !functions.some(
          (f) =>
            f.visibility === "public" &&
            f.kind === kind &&
            f.path === args.path,
        )
      )
        throw new Error();
      const response = await conn.request(
        kind === "query" ? "/fn/query" : "/fn/mutation",
        { path: args.path, args: args.input },
        args.identity as string,
      );
      const { value } = (await response.json()) as { value: unknown };
      return {
        ok: true,
        resultKind: Array.isArray(value)
          ? "array"
          : value === null
            ? "null"
            : typeof value,
        itemCount: Array.isArray(value) ? value.length : undefined,
      };
    }
    default:
      throw new Error();
  }
}
