// MCP 2025-11-25, JSON-RPC 2.0 over newline-delimited stdio.
// Local execution and preview publishing are separately enabled. The agent supplies no command, credential,
// filesystem path, connection URL, SQL, internal function or build flags.
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { productionCall, productionTools } from "./mcp-production.js";
import { LocalSession } from "./mcp-local.js";
import { inspectLocal } from "./mcp-inspect.js";
import type { CliIo, runCli } from "./cli.js";

type Json = Record<string, unknown>;
type Run = typeof runCli;
type Invoke = (args: string[]) => Promise<Json>;
const object = (v: unknown): v is Json => !!v && typeof v === "object" && !Array.isArray(v);
const BRANCH = /^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,62}$/;
const NAME = /^[a-z][a-z0-9-]{0,58}$/;
const TRACE = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,95}$/;

const RPC = { path: /^[A-Za-z0-9_][A-Za-z0-9_/-]{0,96}:[A-Za-z0-9_]{1,64}$/, identity: /^(alice|alex|admin|guest|bob|anonymous)$/ };

const tools: { production?: boolean; calls?: boolean; rpc?: boolean; name: string; description: string; build: boolean; local?: boolean; args: Record<string, RegExp> }[] = [
  ...productionTools,
  { name: "create_local", description: "Create, install and run a local React and SQLite starter. One new project per session. No upload.", local: true, build: true, args: { name: NAME } },
  { name: "start_local", description: "Start the installed Vite starter in the project or restart the app created here.", local: true, build: true, args: {} },
  { name: "inspect_local", description: "Get this session’s local URLs, database engine and HTTP readiness.", local: true, build: false, args: {} },
  { name: "stop_local", description: "Stop both local servers owned by this session. Preserve local data.", local: true, build: true, args: {} },
  { name: "inspect_project", description: "Detect frameworks, database, auth providers and SDK setup. Excludes scripts and paths.", local: true, build: false, args: {} },
  { name: "get_schema", description: "Inspect the running local app’s schema, columns, indexes and row counts.", local: true, build: false, args: {} },
  { name: "list_functions", description: "List local functions, visibility and argument names, workflows, queues and cron jobs.", local: true, build: false, args: {} },
  { name: "inspect_permissions", description: "Review configured access and public entry points. Visibility alone does not verify handler permissions.", local: true, build: false, args: {} },
  { name: "diagnose_local", description: "Check local module errors, dead letters and the last 100 executions.", local: true, build: false, args: {} },
  { name: "get_local_errors", description: "Last 20 local failures with execution IDs, timings and troubleshooting hints.", local: true, build: false, args: {} },
  { name: "explain_failure", description: "Look up a recent local failure by execution ID from get_local_errors.", local: true, build: false, args: { id: TRACE } },
  { name: "inspect_usage", description: "Count local connections, topics, jobs, queues and workflows.", local: true, build: false, args: {} },
  { name: "run_query", description: "Invoke a public local query with a fixture identity and synthetic input. Only returns result shape and array count.", local: true, build: true, calls: true, rpc: true, args: RPC },
  { name: "run_mutation", description: "Invoke a public local mutation with a fixture identity and synthetic input. Changes local data and may trigger app side effects.", local: true, build: true, calls: true, rpc: true, args: RPC },
  { name: "verify_application", description: "Run andromedus verify in the trusted project, including app tests and builds. Returns check statuses and finding codes.", local: true, build: true, calls: true, args: {} },
  { name: "diagnose_preview", description:"Inspect release health and recent failure trace IDs without reading app data.",build:false,args:{branch:BRANCH} },
  { name: "inspect_database", description: "Preview schema version and per-table counts only.", build: false, args: { branch: BRANCH } },
  { name: "get_errors", description: "Last 20 preview failures with timing and trace IDs. Excludes private payloads.", build: false, args: { branch: BRANCH } },
  { name: "trace_request", description: "Look up execution timings and query counters by preview trace ID.", build: false, args: { branch: BRANCH, id: TRACE } },
  { name: "compare_previews", description: "Compare preview URLs, releases, schema versions and row counts.", build: false, args: { left: BRANCH, right: BRANCH } },
  { name: "create_application", description: "Create a new Vite project in a child directory. Does not install dependencies.", build: true, args: { name: NAME } },
  { name: "create_preview", description: "Build the current trusted project and publish or update a public preview.", build: true, args: { branch: BRANCH } },
  { name: "fork_application", description: "Copy preview data into a new public preview of the current trusted project.", build: true, args: { source: BRANCH, destination: BRANCH } },
];

function validInput(input: unknown) {
  if (!object(input)) return false;
  try { return Buffer.byteLength(JSON.stringify(input)) <= 16384; }
  catch { return false; }
}

function count(n: unknown) {
  return typeof n === "number" && Number.isFinite(n) && n >= 0 ? n : undefined;
}

function identifier(value: unknown) {
  return typeof value === "string" && /^[A-Za-z0-9_][A-Za-z0-9_.:/-]{0,127}$/.test(value) ? value : undefined;
}

function deployment(result: Json) {
  return {
    url: typeof result.url === "string" && /^https:\/\/[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.durango\.run\/?$/.test(result.url) ? result.url : undefined,
    release: identifier(result.release),
    expiresAt: typeof result.expiresAt === "string" && Number.isFinite(Date.parse(result.expiresAt))
      ? new Date(result.expiresAt).toISOString() : count(result.expiresAt),
  };
}

function logs(result: Json) {
  if (!Array.isArray(result.logs)) throw new Error();
  return result.logs.filter(object).slice(0, 20).map(log => {
    const detail = object(log.detail) ? log.detail : log;
    const names = (v: unknown) => Array.isArray(v) ? v.slice(0, 100).map(identifier).filter(Boolean) : undefined;
    return {
      id: count(log.id) ?? identifier(log.id), ts: count(log.ts),
      kind: identifier(log.kind), path: identifier(log.path), status: count(log.status) ?? identifier(log.status),
      durationMs: count(log.durationMs), traceId: identifier(log.traceId ?? detail.traceId),
      readTables: names(detail.readTables), writtenTables: names(detail.writtenTables),
      sqlStatements: count(detail.sqlStatements), rowsRead: count(detail.rowsRead),
      rowsWritten: count(detail.rowsWritten), retries: count(detail.retries),
    };
  });
}

async function call(name: string, args: Record<string, string>, run: Invoke) {
  const inspect = async (branch: string) => {
    const result = await run(["schema", "status", "--preview", branch]);
    if (!Array.isArray(result.tables)) throw new Error();
    return {
      version: count(result.version),
      tables: result.tables.slice(0, 256).filter(object).map(t => ({
        name: identifier(t.name), rowCount: count(t.rowCount), columns: count(t.columns), indexes: count(t.indexes),
      })),
      truncated: result.tables.length > 256,
    };
  };
  switch (name) {
    case "diagnose_preview": {
      const result = await run(["doctor","--preview",args.branch!]);
      const sample = object(result.sample) ? result.sample : {};
      return {healthy:result.healthy===true, schemaVersion:count(result.schemaVersion),
        findings:Array.isArray(result.findings) ? result.findings.map(identifier).filter(Boolean) : [],
        calls:count(sample.calls),failures:count(sample.failures),
        traces:Array.isArray(sample.traceIds) ? sample.traceIds.map(identifier).filter(Boolean).slice(0,10) : []};
    }
    case "inspect_database": return inspect(args.branch!);
    case "get_errors": return { logs: logs(await run(["logs", "--errors", "--limit", "20", "--preview", args.branch!])) };
    case "trace_request": return { logs: logs(await run(["trace", args.id!, "--preview", args.branch!])) };
    case "compare_previews": {
      const describe = async (branch: string) => ({
        branch, ...deployment(await run(["preview", "status", branch])), ...await inspect(branch),
      });
      const [left, right] = await Promise.all([describe(args.left!), describe(args.right!)]);
      return { left, right, sameRelease: !!left.release && left.release === right.release };
    }
    case "create_application":
      await run(["create", args.name!]);
      return { created: args.name };
    case "create_preview":
      return deployment(await run(["preview", "--branch", args.branch!]));
    case "fork_application":
      return deployment(await run(["preview", "--branch", args.destination!, "--from", args.source!]));
    default: throw new Error();
  }
}

function isolatedBuild(argv: string[], cwd: string, signal: AbortSignal): Promise<Json> {
  return new Promise((resolve, reject) => {
    const entry = fileURLToPath(new URL(import.meta.url.endsWith(".ts") ? "./mcp-child.ts" : "./mcp-child.js", import.meta.url));
    const child = spawn(process.execPath, [entry, ...argv, "--json"], {
      cwd, env: { ...process.env, ANDROMEDUS_DEPLOY_TOKEN: undefined }, stdio: ["ignore", "ignore", "ignore", "pipe"], timeout: 300_000, signal,
    });
    const stream = child.stdio[3] as NodeJS.ReadableStream;
    let output = "";
    stream.on("data", data => {
      if (output.length > 65536) { child.kill(); reject(new Error()); }
      else output += data.toString();
    });
    stream.on("error", reject);
    child.on("error", reject);
    child.on("close", code => {
      try {
        const structuredFailure = code === 1 && (argv[0] === "verify" || productionTools.some(t => t.argv[0] === argv[0]));
        if ((code !== 0 && !structuredFailure) || output.length > 65536) throw new Error();
        resolve(JSON.parse(output));
      } catch { reject(new Error()); }
    });
  });
}

export function createMcpSession(allowBuild: boolean, invoke: (argv: string[], signal: AbortSignal) => Promise<Json>, local?: LocalSession, allowLocalCalls = false, allowProduction = false, allowDiagnostics = false) {
  const available = tools.filter(t => t.production ? allowProduction || (allowDiagnostics && t.name === "diagnose_production") : t.local ? !!local && (!t.calls || allowLocalCalls) : !t.build || allowBuild);
  let initialized = false;
  let busy = false;
  const active = new Map<string | number, AbortController>();
  return async (line: string) => {
    let request: unknown;
    try { request = JSON.parse(line); }
    catch { return { jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } }; }
    if (!object(request) || request.jsonrpc !== "2.0" || typeof request.method !== "string") {
      return { jsonrpc: "2.0", id: null, error: { code: -32600, message: "Invalid request" } };
    }
    const { id, method } = request;
    const params = object(request.params) ? request.params : {};
    if (id === undefined) {
      if (method === "notifications/cancelled" && (typeof params.requestId === "string" || typeof params.requestId === "number")) {
        active.get(params.requestId)?.abort();
      }
      return;
    }
    if (typeof id !== "string" && typeof id !== "number") {
      return { jsonrpc: "2.0", id: null, error: { code: -32600, message: "Invalid request id" } };
    }
    const result = (value: Json) => ({ jsonrpc: "2.0", id, result: value });
    const error = (code: number, message: string) => ({ jsonrpc: "2.0", id, error: { code, message } });
    if (method === "initialize") {
      initialized = true;
      const version = params.protocolVersion;
      return result({
        protocolVersion: version === "2025-03-26" || version === "2025-06-18" || version === "2024-11-05" ? version : "2025-11-25",
        capabilities: { tools: {} }, serverInfo: { name: "andromedus", version: "1.0.0" },
      });
    }
    if (method === "ping") return result({});
    if (!initialized) return error(-32002, "Initialize the server first");
    if (method === "tools/list") return result({
      tools: available.map(t => ({
        name: t.name, description: t.description, annotations: { readOnlyHint: !t.build },
        inputSchema: {
          type: "object", additionalProperties: false, required: [...Object.keys(t.args), ...(t.rpc ? ["input"] : [])],
          properties: {
            ...Object.fromEntries(Object.entries(t.args).map(([key, re]) => [key, {type: "string", pattern: re.source}])),
            ...(t.rpc ? { input: { type: "object", description: "Synthetic arguments, at most 16 KiB. Never include secrets." } } : {}),
          },
        },
      })),
    });
    if (method !== "tools/call") return error(-32601, "Unknown method");
    const tool = available.find(t => t.name === params.name);
    if (!tool) return error(-32602, "Unknown or disabled tool");
    const args = params.arguments === undefined ? {} : params.arguments;
    if (!object(args) || Object.keys(args).length !== Object.keys(tool.args).length + (tool.rpc ? 1 : 0) ||
        (tool.rpc && !validInput(args.input)) ||
        !Object.entries(tool.args).every(([key, pattern]) => {
          const v = args[key];
          return typeof v === "string" && pattern.test(v) && !v.includes("..") && !v.includes("//") && !v.endsWith("/");
        })) return error(-32602, "Invalid tool arguments");
    if (active.has(id) || active.size >= 8 || (busy && tool.build)) return error(-32000, "Server busy");
    const controller = new AbortController();
    active.set(id, controller);
    if (tool.build) busy = true;
    try {
      const payload = tool.production
        ? await productionCall(tool.name, args as Record<string,string>, argv => invoke(argv,controller.signal))
        : tool.local && local
        ? tool.name === "stop_local" ? await local.stop()
          : tool.name === "inspect_local" ? await local.inspect()
          : tool.name === "start_local" || tool.name === "create_local" ? await local.start(controller.signal, args.name as string | undefined)
          : await inspectLocal(tool.name, args, local, () => isolatedBuild(["verify"], local.directory, controller.signal))
        : await call(tool.name, args as Record<string, string>, argv => invoke(argv, controller.signal));
      if (!controller.signal.aborted) return result({
        ...(tool.production && "ok" in payload && payload.ok === false ? { isError: true } : {}),
        content: [{ type: "text", text: JSON.stringify(payload) }],
      });
    } catch {
      // Do not forward unstructured CLI logs, server errors, paths, or build output.
      if (!controller.signal.aborted) return result({ isError: true, content: [{ type: "text", text:
        tool.production ? "Production operation failed. Inspect the linked project and active releases before retrying." :
        tool.rpc ? "Local call failed. Check list_functions, identity and get_local_errors before retrying." :
        tool.local ? "Local operation failed. Check the project and dependencies, or stop the running app before restarting." : "Preview operation failed. Check the branch, preview expiry and project setup in the local CLI." }] });
    } finally {
      active.delete(id);
      if (tool.build) busy = false;
    }
  };
}

export async function runMcp(io: CliIo, cli: Run, allowBuild = false, allowLocal = false, allowLocalCalls = false, allowProduction = false, allowDiagnostics = false): Promise<number> {
  if (allowLocalCalls && !allowLocal) throw new Error("--allow-local-calls requires --allow-local.");
  const local = allowLocal ? new LocalSession(io.cwd) : undefined;
  const dispatch = createMcpSession(allowBuild, async (argv, signal) => {
    if ((allowProduction || (allowDiagnostics && argv[0] === "diagnostics")) && productionTools.some(t => t.argv.every((value, i) => argv[i] === value))) return isolatedBuild(argv, io.cwd, signal);
    if (argv[0] === "preview" && argv[1] === "--branch") return isolatedBuild(argv, io.cwd, signal);
    let text = "";
    const code = await cli([...argv, "--json"], {
      ...io, signal, stdout: value => { text = value; }, stderr: () => {},
      fetch: (url, options) => (io.fetch ?? fetch)(url, {
        ...options,
        signal: options?.signal && AbortSignal.any ? AbortSignal.any([signal, options.signal]) : signal,
      }),
    });
    if (code !== 0) throw new Error();
    return JSON.parse(text);
  }, local, allowLocalCalls, allowProduction, allowDiagnostics);
  const lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
  const pending = new Set<Promise<void>>();
  const shutdown = () => lines.close();
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);
  try {
    for await (const line of lines) {
      const task = dispatch(line).then(reply => {
        if (reply) io.stdout(JSON.stringify(reply));
      });
      pending.add(task);
      void task.finally(() => pending.delete(task));
    }
  } finally {
    process.off("SIGINT", shutdown);
    process.off("SIGTERM", shutdown);
    await local?.stop();
    await Promise.all(pending);
  }
  return 0;
}
