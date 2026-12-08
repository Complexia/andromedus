#!/usr/bin/env node
import { existsSync, readFileSync, realpathSync, writeFileSync } from "node:fs";
import { basename, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  detectProjectFrameworks,
  ensureAndromedusGitignore,
  loadOrCreateLocalCredentials,
  sanitizeProjectSlug,
  startLocalDevServer,
  writeAndromedusEnvFile,
  type DetectedFramework,
  type LocalDevCredentials,
  type LocalDevServer,
  type LocalDevServerOptions,
  type WriteAndromedusEnvFileOptions,
  type WriteAndromedusEnvFileResult,
} from "./dev-server.js";
import { createClientToken, createLiveServer, type FetchLike } from "./server.js";

export {
  detectProjectFrameworks,
  ensureAndromedusGitignore,
  loadOrCreateLocalCredentials,
  sanitizeProjectSlug,
  startLocalDevServer,
  writeAndromedusEnvFile,
  type DetectedFramework,
  type LocalDevCredentials,
  type LocalDevServer,
  type LocalDevServerOptions,
  type WriteAndromedusEnvFileOptions,
  type WriteAndromedusEnvFileResult,
};

const DEFAULT_EDGE_URL = "https://api.andromedus.dev";
const DEFAULT_CONTROL_URL = "https://andromedus.dev";
const CONSOLE_URL = "https://andromedus.dev";
const CLI_VERSION = "0.2.2";

const BOOLEAN_FLAGS = new Set([
  "help",
  "version",
  "json",
  "force",
  "cloud",
  "new",
  "no-env",
  "reset",
  "strict-port",
]);

export interface AndromedusConfigFile {
  url?: string;
  project?: string;
}

export interface CloudSandboxProject {
  id: string;
  slug: string;
  name: string;
  endpointUrl?: string;
  edgeUrl?: string;
  isAnonymous?: boolean;
  expiresAt?: string | null;
  claimedAt?: string | null;
}

export interface CloudSandboxCredentials {
  publishableKey: string;
  secretKey: string;
  signingSecret: string;
}

export interface CloudSandboxClaim {
  token: string;
  url: string;
  expiresAt?: string | null;
}

export interface CloudSandboxRecord {
  controlUrl: string;
  status?: string;
  project: CloudSandboxProject;
  credentials: CloudSandboxCredentials;
  claim: CloudSandboxClaim;
  limits?: Record<string, unknown>;
  createdAt?: string;
}

interface ClaimStatusResponse {
  status?: string;
  project?: Partial<CloudSandboxProject>;
  projectSlug?: string;
  claim?: Partial<CloudSandboxClaim>;
  claimUrl?: string;
  url?: string;
  expiresAt?: string | null;
  claimedAt?: string | null;
  error?: string;
  message?: string;
}

export interface CliIo {
  stdout: (line: string) => void;
  stderr: (line: string) => void;
  cwd: string;
  env: Record<string, string | undefined>;
  fetch?: FetchLike;
  /** Optional abort signal for stopping `andromedus dev` cleanly in tests or wrappers. */
  signal?: AbortSignal;
}

interface ParsedArgs {
  positionals: string[];
  flags: Record<string, string | boolean>;
}

function isNegativeNumber(token: string): boolean {
  return /^-(?:\d+\.?\d*|\.\d+)$/.test(token);
}

export function parseArgs(argv: readonly string[]): ParsedArgs {
  const positionals: string[] = [];
  const flags: Record<string, string | boolean> = {};

  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i]!;
    if (token === "--") {
      positionals.push(...argv.slice(i + 1));
      break;
    }
    if (token.startsWith("--")) {
      const eq = token.indexOf("=");
      if (eq !== -1) {
        flags[token.slice(2, eq)] = token.slice(eq + 1);
      } else {
        const key = token.slice(2);
        const next = argv[i + 1];
        if (!BOOLEAN_FLAGS.has(key) && next !== undefined && (!next.startsWith("-") || isNegativeNumber(next))) {
          flags[key] = next;
          i += 1;
        } else {
          flags[key] = true;
        }
      }
    } else if (token.startsWith("-") && token.length === 2 && !isNegativeNumber(token)) {
      const short = token.slice(1);
      const mapped =
        short === "h"
          ? "help"
          : short === "v"
            ? "version"
            : short === "p"
              ? "project"
              : short === "u"
                ? "url"
                : short;
      const next = argv[i + 1];
      if (!BOOLEAN_FLAGS.has(mapped) && next !== undefined && (!next.startsWith("-") || isNegativeNumber(next))) {
        flags[mapped] = next;
        i += 1;
      } else {
        flags[mapped] = true;
      }
    } else {
      positionals.push(token);
    }
  }

  return { positionals, flags };
}

function flagString(flags: Record<string, string | boolean>, key: string): string | undefined {
  const value = flags[key];
  return typeof value === "string" && value.trim() ? value.trim() : undefined;
}

function envString(env: Record<string, string | undefined>, key: string): string | undefined {
  const value = env[key];
  return typeof value === "string" && value.trim() ? value.trim() : undefined;
}

export function parseDotEnv(content: string): Record<string, string> {
  const result: Record<string, string> = {};
  const lines = content.split(/\r?\n/);

  for (const rawLine of lines) {
    let line = rawLine.trim();
    if (!line || line.startsWith("#")) continue;
    if (/^export\s+/.test(line)) {
      line = line.replace(/^export\s+/, "").trim();
    }
    const eq = line.indexOf("=");
    if (eq <= 0) continue;

    const key = line.slice(0, eq).trim();
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) continue;

    const rawVal = line.slice(eq + 1).trim();
    let value: string;

    if (rawVal.startsWith("\"")) {
      let out = "";
      let i = 1;
      while (i < rawVal.length) {
        const ch = rawVal[i]!;
        if (ch === "\\" && i + 1 < rawVal.length) {
          const next = rawVal[i + 1]!;
          if (next === "n") out += "\n";
          else if (next === "r") out += "\r";
          else if (next === "t") out += "\t";
          else if (next === "\"" || next === "\\") out += next;
          else out += `\\${next}`;
          i += 2;
          continue;
        }
        if (ch === "\"") {
          break;
        }
        out += ch;
        i += 1;
      }
      value = out;
    } else if (rawVal.startsWith("'")) {
      const closing = rawVal.indexOf("'", 1);
      value = closing === -1 ? rawVal.slice(1) : rawVal.slice(1, closing);
    } else if (rawVal.startsWith("#")) {
      value = "";
    } else {
      value = rawVal.replace(/\s+#.*$/, "").trim();
    }

    result[key] = value;
  }

  return result;
}

export function loadDotEnvFiles(cwd: string): Record<string, string> {
  const merged: Record<string, string> = {};
  for (const filename of [".env.local", ".env"]) {
    const filePath = resolve(cwd, filename);
    if (!existsSync(filePath)) continue;
    try {
      const parsed = parseDotEnv(readFileSync(filePath, "utf8"));
      for (const [key, value] of Object.entries(parsed)) {
        if (!(key in merged)) {
          merged[key] = value;
        }
      }
    } catch {
      // Ignore unreadable env files
    }
  }
  return merged;
}

function resolveEffectiveEnv(io: CliIo): Record<string, string | undefined> {
  const fromFiles = loadDotEnvFiles(io.cwd);
  const merged: Record<string, string | undefined> = { ...fromFiles };
  for (const [key, value] of Object.entries(io.env)) {
    if (value !== undefined) {
      merged[key] = value;
    }
  }
  return merged;
}

function loadConfigFile(cwd: string): { path: string; config: AndromedusConfigFile } | null {
  const filePath = resolve(cwd, "andromedus.json");
  if (!existsSync(filePath)) return null;
  try {
    const raw = readFileSync(filePath, "utf8");
    const parsed = JSON.parse(raw) as AndromedusConfigFile;
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    return { path: filePath, config: parsed };
  } catch {
    return null;
  }
}

function writeConfigFile(cwd: string, patch: AndromedusConfigFile, onlyIfMissing: boolean): { path: string; written: boolean } {
  const targetPath = resolve(cwd, "andromedus.json");
  if (onlyIfMissing && existsSync(targetPath)) {
    return { path: targetPath, written: false };
  }
  let existing: Record<string, unknown> = {};
  if (existsSync(targetPath)) {
    try {
      const parsed = JSON.parse(readFileSync(targetPath, "utf8"));
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        existing = parsed as Record<string, unknown>;
      }
    } catch {
      existing = {};
    }
  }
  const next = { ...existing, ...patch };
  writeFileSync(targetPath, `${JSON.stringify(next, null, 2)}\n`, "utf8");
  return { path: targetPath, written: true };
}

function cloudSandboxPath(cwd: string): string {
  return resolve(cwd, ".andromedus", "cloud-sandbox.json");
}

function loadCachedCloudSandbox(cwd: string): CloudSandboxRecord | null {
  const path = cloudSandboxPath(cwd);
  if (!existsSync(path)) return null;
  try {
    const parsed = JSON.parse(readFileSync(path, "utf8")) as CloudSandboxRecord;
    if (!parsed || typeof parsed !== "object" || !parsed.claim?.token || !parsed.project?.slug || !parsed.credentials) {
      return null;
    }
    return parsed;
  } catch {
    return null;
  }
}

function saveCachedCloudSandbox(cwd: string, record: CloudSandboxRecord): string {
  ensureAndromedusGitignore(cwd);
  const path = cloudSandboxPath(cwd);
  writeFileSync(path, `${JSON.stringify(record, null, 2)}\n`, "utf8");
  return path;
}

function isTimestampExpired(iso: string | null | undefined): boolean {
  if (!iso) return false;
  const ts = Date.parse(iso);
  if (!Number.isFinite(ts)) return false;
  return ts <= Date.now();
}

function resolveControlUrl(flags: Record<string, string | boolean>, io: CliIo, fallback?: string): string {
  return (
    flagString(flags, "control-url") ??
    envString(io.env, "ANDROMEDUS_CONTROL_URL") ??
    fallback ??
    DEFAULT_CONTROL_URL
  ).replace(/\/+$/, "");
}

function resolveRuntimeConfig(flags: Record<string, string | boolean>, io: CliIo) {
  const file = loadConfigFile(io.cwd);
  const url = (
    flagString(flags, "url") ??
    envString(io.env, "ANDROMEDUS_URL") ??
    envString(io.env, "DURANGO_LIVE_URL") ??
    file?.config.url ??
    DEFAULT_EDGE_URL
  ).replace(/\/+$/, "");

  const project =
    flagString(flags, "project") ??
    envString(io.env, "ANDROMEDUS_PROJECT") ??
    envString(io.env, "DURANGO_LIVE_PROJECT") ??
    file?.config.project;

  const secretKey =
    flagString(flags, "secret-key") ??
    envString(io.env, "ANDROMEDUS_SECRET_KEY") ??
    envString(io.env, "DURANGO_LIVE_SECRET_KEY");

  const publishableKey =
    flagString(flags, "publishable-key") ??
    envString(io.env, "ANDROMEDUS_PUBLISHABLE_KEY") ??
    envString(io.env, "DURANGO_LIVE_PUBLISHABLE_KEY");

  const jwtSecret =
    flagString(flags, "secret") ??
    envString(io.env, "ANDROMEDUS_JWT_SECRET") ??
    envString(io.env, "DURANGO_LIVE_JWT_SECRET");

  return { url, project, secretKey, publishableKey, jwtSecret, configPath: file?.path ?? null };
}

function parseJsonArg(raw: string, label: string): unknown {
  try {
    return JSON.parse(raw);
  } catch {
    throw new Error(`Invalid JSON for ${label}.`);
  }
}

async function safeParseJsonResponse<T>(res: Response): Promise<T | null> {
  const text = await res.text();
  if (!text.trim()) return null;
  try {
    return JSON.parse(text) as T;
  } catch {
    return null;
  }
}

function printHelp(stdout: (line: string) => void): void {
  stdout(
    [
      `andromedus v${CLI_VERSION} — Realtime edge backend CLI (Powered by Durango)`,
      "",
      "Usage:",
      "  andromedus <command> [options]",
      "",
      "Zero-account quickstart:",
      "  dev [--port <n>] [--host <host>] [--project <slug>]    Start a local Andromedus dev server (no account)",
      "      [--db <path>] [--env-file <path>] [--no-env] [--reset] [--strict-port]",
      "  dev --cloud [--new] [--name <name>] [--env-file <path>] Provision a free temporary cloud sandbox + claim URL",
      "      [--control-url <url>] [--no-env]",
      "  claim [token] [--control-url <url>]                    Inspect claim status for your cloud sandbox",
      "",
      "Project & runtime commands:",
      "  init [--project <slug>] [--url <url>] [--force]        Create andromedus.json in this project",
      "  status                                                 Show resolved project & environment config",
      "  health [--url <url>]                                   Ping the Andromedus edge runtime (/healthz)",
      "  console                                                Print the Andromedus web console URL",
      "  token mint --user <id> [--secret <key>]                Mint a signed HS256 client JWT",
      "             [--email <email>] [--name <name>] [--ttl <seconds>]",
      "  publish <topic> --event <name> [--payload <json>]      Push a direct realtime delta to subscribers",
      "          [--shard <key>]",
      "  state get <key> [--shard <key>]                        Read a hot DO-SQLite state key",
      "  state set <key> <json> [--ttl-ms <ms>] [--shard <key>] Write a hot state value",
      "  state incr <key> [delta] [--by <n>] [--shard <key>]    Atomically increment a hot state counter",
      "  state delete <key> [--shard <key>]                     Delete a hot state key",
      "  queues send <queue> --payload <json> [--delay <sec>] [--shard <key>]",
      "  queues dlq <queue> [--shard <key>]                     Inspect dead-letter queue entries",
      "",
      "Global options:",
      "  --url <url>             Edge base URL (default: https://api.andromedus.dev)",
      "  --project <slug>        Project slug (or ANDROMEDUS_PROJECT / andromedus.json)",
      "  --secret-key <key>      Server API key (or ANDROMEDUS_SECRET_KEY)",
      "  --json                  Print raw JSON output where applicable",
      "  -v, --version           Print version",
      "  -h, --help              Show this help",
      "",
      `Console & API keys: ${CONSOLE_URL}`,
    ].join("\n"),
  );
}

function requireServerClient(flags: Record<string, string | boolean>, io: CliIo) {
  const cfg = resolveRuntimeConfig(flags, io);
  if (!cfg.project) {
    throw new Error(
      "Missing project slug. Pass --project <slug>, set ANDROMEDUS_PROJECT, or run `andromedus init --project <slug>`.",
    );
  }
  if (!cfg.secretKey) {
    throw new Error(
      `Missing server API key. Pass --secret-key <key> or set ANDROMEDUS_SECRET_KEY (get one at ${CONSOLE_URL}).`,
    );
  }
  return createLiveServer({
    url: cfg.url,
    project: cfg.project,
    secretKey: cfg.secretKey,
    fetch: io.fetch,
  });
}

async function waitForShutdown(signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return;
  await new Promise<void>((resolveWait) => {
    let settled = false;
    const finish = () => {
      if (settled) return;
      settled = true;
      process.off("SIGINT", finish);
      process.off("SIGTERM", finish);
      signal?.removeEventListener("abort", finish);
      resolveWait();
    };
    process.once("SIGINT", finish);
    process.once("SIGTERM", finish);
    signal?.addEventListener("abort", finish, { once: true });
  });
}

async function runLocalDevCommand(flags: Record<string, string | boolean>, io: CliIo, asJson: boolean): Promise<number> {
  const portRaw = flagString(flags, "port");
  let port: number | undefined;
  if (portRaw !== undefined) {
    port = Number(portRaw);
    if (!Number.isInteger(port) || port < 0 || port > 65535) {
      throw new Error(`Invalid --port value ${JSON.stringify(portRaw)}. Expected an integer between 0 and 65535.`);
    }
  }

  const host = flagString(flags, "host");
  const project = flagString(flags, "project");
  const dbPath = flagString(flags, "db");
  const envFile = flagString(flags, "env-file");
  const noEnv = flags["no-env"] === true;
  const reset = flags.reset === true;
  const strictPort = flags["strict-port"] === true;

  const devServer = await startLocalDevServer({
    cwd: io.cwd,
    port,
    host,
    project,
    dbPath,
    reset,
    strictPort,
    fetch: io.fetch,
  });

  try {
    let envResult: WriteAndromedusEnvFileResult | null = null;
    if (!noEnv) {
      envResult = writeAndromedusEnvFile({
        cwd: io.cwd,
        envFile,
        url: devServer.url,
        project: devServer.project,
        publishableKey: devServer.credentials.publishableKey,
        secretKey: devServer.credentials.secretKey,
        signingSecret: devServer.credentials.signingSecret,
        mode: "local",
      });
    }

    const configResult = writeConfigFile(
      io.cwd,
      { url: devServer.url, project: devServer.project },
      true,
    );

    if (asJson) {
      io.stdout(
        JSON.stringify({
          ok: true,
          mode: "local",
          url: devServer.url,
          wsUrl: devServer.wsUrl,
          host: devServer.host,
          port: devServer.port,
          project: devServer.project,
          credentials: {
            publishableKey: devServer.credentials.publishableKey,
            secretKey: devServer.credentials.secretKey,
            signingSecret: devServer.credentials.signingSecret,
          },
          dbPath: devServer.dbPath,
          storageBackend: devServer.storageBackend,
          envFile: envResult?.path ?? null,
          frameworks: envResult?.frameworks ?? [],
          configFile: configResult.path,
          configCreated: configResult.written,
        }),
      );
    } else {
      const lines = [
        `Andromedus local dev server running (no account required)`,
        "",
        `  HTTP URL:        ${devServer.url}`,
        `  WebSocket URL:   ${devServer.wsUrl}`,
        `  Project:         ${devServer.project}`,
        `  Storage:         ${devServer.dbPath} (${devServer.storageBackend})`,
        "",
        `  Publishable key: ${devServer.credentials.publishableKey}`,
        `  Secret key:      ${devServer.credentials.secretKey}`,
        `  JWT secret:      ${devServer.credentials.signingSecret}`,
      ];
      if (envResult) {
        const fwSuffix = envResult.frameworks.length > 0 ? ` (${envResult.frameworks.join(", ")})` : "";
        lines.push("", `  Updated env:     ${envResult.path}${fwSuffix}`);
      }
      if (configResult.written) {
        lines.push(`  Created config:  ${configResult.path}`);
      }
      lines.push("", "Ready. Press Ctrl+C to stop.");
      io.stdout(lines.join("\n"));
    }

    await waitForShutdown(io.signal);
    return 0;
  } finally {
    await devServer.close();
  }
}

async function runCloudDevCommand(flags: Record<string, string | boolean>, io: CliIo, asJson: boolean): Promise<number> {
  const fetchFn = io.fetch ?? globalThis.fetch;
  if (!fetchFn) {
    throw new Error("No `fetch` implementation available in this runtime.");
  }

  const controlUrl = resolveControlUrl(flags, io);
  const forceNew = flags.new === true;
  const customName = flagString(flags, "name");
  const envFile = flagString(flags, "env-file");
  const noEnv = flags["no-env"] === true;

  let record: CloudSandboxRecord | null = null;
  let reused = false;

  if (!forceNew) {
    const cached = loadCachedCloudSandbox(io.cwd);
    if (
      cached &&
      cached.controlUrl.replace(/\/+$/, "") === controlUrl &&
      (cached.status === "claimed" || !isTimestampExpired(cached.claim.expiresAt ?? cached.project.expiresAt))
    ) {
      try {
        const checkRes = await fetchFn(`${controlUrl}/api/live/claim/${encodeURIComponent(cached.claim.token)}`, {
          method: "GET",
          headers: { Accept: "application/json" },
        });
        if (checkRes.ok) {
          const checkBody = await safeParseJsonResponse<ClaimStatusResponse>(checkRes);
          const status = checkBody?.status ?? "claimable";
          if (status === "claimable" || status === "claimed") {
            record = {
              ...cached,
              status,
              project: {
                ...cached.project,
                ...(checkBody?.project?.expiresAt !== undefined ? { expiresAt: checkBody.project.expiresAt } : {}),
                ...(checkBody?.claimedAt !== undefined ? { claimedAt: checkBody.claimedAt } : {}),
              },
              claim: {
                ...cached.claim,
                ...(checkBody?.claim?.url ? { url: checkBody.claim.url } : checkBody?.claimUrl ? { url: checkBody.claimUrl } : {}),
                ...(checkBody?.expiresAt !== undefined ? { expiresAt: checkBody.expiresAt } : {}),
              },
            };
            reused = true;
            saveCachedCloudSandbox(io.cwd, record);
          }
        }
      } catch {
        // Network/check failure -> fall through to provision a fresh sandbox
      }
    }
  }

  if (!record) {
    const sandboxName = customName ?? (basename(resolve(io.cwd)) || "andromedus-sandbox");
    const res = await fetchFn(`${controlUrl}/api/live/sandbox`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "application/json",
      },
      body: JSON.stringify({ name: sandboxName }),
    });

    const parsed = await safeParseJsonResponse<{
      project?: CloudSandboxProject;
      credentials?: CloudSandboxCredentials;
      claim?: CloudSandboxClaim;
      limits?: Record<string, unknown>;
      error?: string;
      message?: string;
    }>(res);

    if (!res.ok || !parsed?.project || !parsed?.credentials || !parsed?.claim) {
      const detail = parsed?.message ?? parsed?.error ?? `HTTP ${res.status}`;
      throw new Error(`Failed to provision cloud sandbox at ${controlUrl}/api/live/sandbox: ${detail}`);
    }

    record = {
      controlUrl,
      status: "claimable",
      project: parsed.project,
      credentials: parsed.credentials,
      claim: parsed.claim,
      limits: parsed.limits,
      createdAt: new Date().toISOString(),
    };
    saveCachedCloudSandbox(io.cwd, record);
  }

  const edgeUrl = (record.project.edgeUrl || record.project.endpointUrl || DEFAULT_EDGE_URL).replace(/\/+$/, "");

  let envResult: WriteAndromedusEnvFileResult | null = null;
  if (!noEnv) {
    envResult = writeAndromedusEnvFile({
      cwd: io.cwd,
      envFile,
      url: edgeUrl,
      project: record.project.slug,
      publishableKey: record.credentials.publishableKey,
      secretKey: record.credentials.secretKey,
      signingSecret: record.credentials.signingSecret,
      mode: "cloud",
      claimUrl: record.claim.url,
    });
  }

  const configResult = writeConfigFile(
    io.cwd,
    { url: edgeUrl, project: record.project.slug },
    false,
  );

  if (asJson) {
    io.stdout(
      JSON.stringify(
        {
          ok: true,
          mode: "cloud",
          reused,
          controlUrl,
          status: record.status ?? "claimable",
          project: record.project,
          credentials: record.credentials,
          claim: record.claim,
          limits: record.limits ?? null,
          envFile: envResult?.path ?? null,
          frameworks: envResult?.frameworks ?? [],
          configFile: configResult.path,
        },
        null,
        2,
      ),
    );
  } else {
    const expiresAt = record.claim.expiresAt ?? record.project.expiresAt ?? null;
    const lines = [
      reused
        ? `Reusing active Andromedus Cloud sandbox (${record.status ?? "claimable"})`
        : `Provisioned temporary Andromedus Cloud sandbox (no account required)`,
      "",
      `  Edge URL:        ${edgeUrl}`,
      `  Project:         ${record.project.slug}`,
      `  Publishable key: ${record.credentials.publishableKey}`,
      `  Secret key:      ${record.credentials.secretKey}`,
      `  JWT secret:      ${record.credentials.signingSecret}`,
    ];
    if (expiresAt) {
      lines.push(`  Expires at:      ${expiresAt}`);
    }
    if (envResult) {
      const fwSuffix = envResult.frameworks.length > 0 ? ` (${envResult.frameworks.join(", ")})` : "";
      lines.push("", `  Updated env:     ${envResult.path}${fwSuffix}`);
    }
    lines.push(`  Updated config:  ${configResult.path}`);
    lines.push(
      "",
      `  Claim URL:       ${record.claim.url}`,
      "  Open the Claim URL in your browser to keep this project permanently, or run `andromedus claim` to check status.",
    );
    io.stdout(lines.join("\n"));
  }

  return 0;
}

async function runClaimCommand(
  tokenArg: string | undefined,
  flags: Record<string, string | boolean>,
  io: CliIo,
  asJson: boolean,
): Promise<number> {
  const fetchFn = io.fetch ?? globalThis.fetch;
  if (!fetchFn) {
    throw new Error("No `fetch` implementation available in this runtime.");
  }

  const cached = loadCachedCloudSandbox(io.cwd);
  const token = tokenArg?.trim() || cached?.claim.token;
  if (!token) {
    throw new Error(
      "Missing claim token. Pass a token (`andromedus claim <token>`) or run `andromedus dev --cloud` first.",
    );
  }

  const controlUrl = resolveControlUrl(flags, io, cached?.controlUrl);
  const res = await fetchFn(`${controlUrl}/api/live/claim/${encodeURIComponent(token)}`, {
    method: "GET",
    headers: { Accept: "application/json" },
  });
  const body = await safeParseJsonResponse<ClaimStatusResponse>(res);

  if (!res.ok && !body?.status) {
    if (res.status === 410) {
      const fallback = {
        status: "expired",
        token,
        projectSlug: cached?.project.slug ?? null,
        expiresAt: cached?.claim.expiresAt ?? cached?.project.expiresAt ?? null,
        claimUrl: cached?.claim.url ?? `${controlUrl}/claim/${token}`,
      };
      if (asJson) {
        io.stdout(JSON.stringify(fallback, null, 2));
      } else {
        io.stdout(`Status:     expired`);
        if (fallback.projectSlug) io.stdout(`Project:    ${fallback.projectSlug}`);
        io.stdout(`Claim URL:  ${fallback.claimUrl}`);
      }
      return 0;
    }
    const detail = body?.message ?? body?.error ?? `HTTP ${res.status}`;
    throw new Error(`Failed to check claim status: ${detail}`);
  }

  const status = body?.status ?? "claimable";
  const projectSlug = body?.project?.slug ?? body?.projectSlug ?? cached?.project.slug ?? null;
  const expiresAt = body?.expiresAt ?? body?.claim?.expiresAt ?? body?.project?.expiresAt ?? cached?.claim.expiresAt ?? null;
  const claimedAt = body?.claimedAt ?? body?.project?.claimedAt ?? null;
  const claimUrl = body?.claim?.url ?? body?.claimUrl ?? body?.url ?? cached?.claim.url ?? `${controlUrl}/claim/${token}`;

  const output = {
    status,
    token,
    projectSlug,
    expiresAt,
    claimedAt,
    claimUrl,
    ...(body?.project ? { project: body.project } : {}),
  };

  if (asJson) {
    io.stdout(JSON.stringify(output, null, 2));
  } else {
    io.stdout(`Status:     ${status}`);
    if (projectSlug) io.stdout(`Project:    ${projectSlug}`);
    if (expiresAt) io.stdout(`Expires at: ${expiresAt}`);
    if (claimedAt) io.stdout(`Claimed at: ${claimedAt}`);
    io.stdout(`Claim URL:  ${claimUrl}`);
  }

  return 0;
}

export async function runCli(argv: readonly string[], customIo?: Partial<CliIo>): Promise<number> {
  const baseIo: CliIo = {
    stdout: customIo?.stdout ?? ((line) => process.stdout.write(`${line}\n`)),
    stderr: customIo?.stderr ?? ((line) => process.stderr.write(`${line}\n`)),
    cwd: customIo?.cwd ?? process.cwd(),
    env: customIo?.env ?? process.env,
    fetch: customIo?.fetch,
    signal: customIo?.signal,
  };
  const io: CliIo = {
    ...baseIo,
    env: resolveEffectiveEnv(baseIo),
  };

  const { positionals, flags } = parseArgs(argv);
  const asJson = flags.json === true;

  if (flags.version === true) {
    io.stdout(CLI_VERSION);
    return 0;
  }

  const [cmd, sub, arg1, arg2] = positionals;
  if (!cmd || cmd === "help" || flags.help === true) {
    printHelp(io.stdout);
    return 0;
  }

  try {
    if (cmd === "dev") {
      if (flags.cloud === true) {
        return await runCloudDevCommand(flags, io, asJson);
      }
      return await runLocalDevCommand(flags, io, asJson);
    }

    if (cmd === "claim") {
      return await runClaimCommand(sub, flags, io, asJson);
    }

    if (cmd === "console") {
      io.stdout(CONSOLE_URL);
      return 0;
    }

    if (cmd === "init") {
      const targetPath = resolve(io.cwd, "andromedus.json");
      if (existsSync(targetPath) && flags.force !== true) {
        throw new Error("andromedus.json already exists. Pass --force to overwrite.");
      }
      const cfg = resolveRuntimeConfig(flags, io);
      const nextConfig: AndromedusConfigFile = {
        url: cfg.url,
        project: flagString(flags, "project") ?? cfg.project ?? "my-app",
      };
      writeFileSync(targetPath, `${JSON.stringify(nextConfig, null, 2)}\n`, "utf8");
      if (asJson) {
        io.stdout(JSON.stringify({ ok: true, path: targetPath, config: nextConfig }, null, 2));
      } else {
        io.stdout(`Created ${targetPath}`);
        io.stdout("");
        io.stdout("Next steps:");
        io.stdout("  • Local dev (no account):  bunx andromedus dev");
        io.stdout("  • Cloud sandbox (no acct): bunx andromedus dev --cloud");
        io.stdout(`  • Or manage keys at:       ${CONSOLE_URL}`);
        io.stdout("  • Install the SDK:         bun add andromedus");
      }
      return 0;
    }

    if (cmd === "status") {
      const cfg = resolveRuntimeConfig(flags, io);
      const summary = {
        url: cfg.url,
        project: cfg.project ?? null,
        configFile: cfg.configPath,
        hasPublishableKey: Boolean(cfg.publishableKey),
        hasSecretKey: Boolean(cfg.secretKey),
        hasJwtSecret: Boolean(cfg.jwtSecret),
        consoleUrl: CONSOLE_URL,
      };
      if (asJson) {
        io.stdout(JSON.stringify(summary, null, 2));
      } else {
        io.stdout(`Edge URL:        ${summary.url}`);
        io.stdout(`Project:         ${summary.project ?? "(not set)"}`);
        io.stdout(`Config file:     ${summary.configFile ?? "(none)"}`);
        io.stdout(`Publishable key: ${summary.hasPublishableKey ? "configured" : "not set"}`);
        io.stdout(`Secret key:      ${summary.hasSecretKey ? "configured" : "not set"}`);
        io.stdout(`JWT secret:      ${summary.hasJwtSecret ? "configured" : "not set"}`);
        io.stdout(`Console:         ${summary.consoleUrl}`);
      }
      return 0;
    }

    if (cmd === "health") {
      const cfg = resolveRuntimeConfig(flags, io);
      const fetchFn = io.fetch ?? globalThis.fetch;
      const started = Date.now();
      const res = await fetchFn(`${cfg.url}/healthz`);
      const latencyMs = Date.now() - started;
      const text = await res.text();
      let body: unknown = text;
      try {
        body = JSON.parse(text);
      } catch {
        // plain text response
      }
      if (asJson) {
        io.stdout(JSON.stringify({ ok: res.ok, status: res.status, latencyMs, url: cfg.url, body }, null, 2));
      } else {
        io.stdout(`${res.ok ? "OK" : "ERROR"} ${res.status} · ${cfg.url}/healthz (${latencyMs}ms)`);
      }
      return res.ok ? 0 : 1;
    }

    if (cmd === "token") {
      if (sub !== "mint") {
        throw new Error("Unknown token subcommand. Use: andromedus token mint --user <id>");
      }
      const userId = flagString(flags, "user");
      if (!userId) {
        throw new Error("Missing --user <id>.");
      }
      const secret = resolveRuntimeConfig(flags, io).jwtSecret;
      if (!secret) {
        throw new Error("Missing signing secret. Pass --secret <key> or set ANDROMEDUS_JWT_SECRET.");
      }
      const ttlRaw = flagString(flags, "ttl");
      const expiresInSeconds = ttlRaw ? Number(ttlRaw) : 3600;
      const token = await createClientToken({
        secret,
        user: {
          id: userId,
          email: flagString(flags, "email"),
          name: flagString(flags, "name"),
        },
        issuer: flagString(flags, "issuer"),
        audience: flagString(flags, "audience"),
        expiresInSeconds,
      });
      if (asJson) {
        io.stdout(JSON.stringify({ token, userId, expiresInSeconds }, null, 2));
      } else {
        io.stdout(token);
      }
      return 0;
    }

    if (cmd === "publish") {
      const topic = sub;
      if (!topic) {
        throw new Error("Usage: andromedus publish <topic> --event <name> [--payload <json>]");
      }
      const event = flagString(flags, "event");
      if (!event) {
        throw new Error("Missing --event <name>.");
      }
      const payloadRaw = flagString(flags, "payload");
      const payload = payloadRaw ? parseJsonArg(payloadRaw, "--payload") : {};
      const shardKey = flagString(flags, "shard");
      const server = requireServerClient(flags, io);
      const result = await server.publish(topic, { event, payload }, shardKey ? { shardKey } : undefined);
      io.stdout(JSON.stringify(result, null, 2));
      return 0;
    }

    if (cmd === "state") {
      const server = requireServerClient(flags, io);
      const shardKey = flagString(flags, "shard");
      const routing = shardKey ? { shardKey } : undefined;
      if (sub === "get") {
        if (!arg1) throw new Error("Usage: andromedus state get <key>");
        const entry = await server.state.get(arg1, routing);
        io.stdout(JSON.stringify(entry, null, 2));
        return 0;
      }
      if (sub === "set") {
        if (!arg1 || arg2 === undefined) throw new Error("Usage: andromedus state set <key> <json>");
        const ttlMsRaw = flagString(flags, "ttl-ms");
        const ttlMs = ttlMsRaw ? Number(ttlMsRaw) : undefined;
        const entry = await server.state.set(arg1, parseJsonArg(arg2, "<json>"), {
          ...(routing ?? {}),
          ...(ttlMs !== undefined ? { ttlMs } : {}),
        });
        io.stdout(JSON.stringify(entry, null, 2));
        return 0;
      }
      if (sub === "incr") {
        if (!arg1) throw new Error("Usage: andromedus state incr <key> [delta] [--by <n>] [--shard <key>]");
        const hasByFlag = flags.by !== undefined;
        const hasPositional = arg2 !== undefined;
        if (hasByFlag && hasPositional) {
          throw new Error(
            "Cannot specify both a positional delta and --by. Usage: andromedus state incr <key> [delta] [--by <n>] [--shard <key>]",
          );
        }
        let delta = 1;
        if (hasByFlag) {
          if (typeof flags.by !== "string" || !flags.by.trim()) {
            throw new Error("Invalid increment delta for --by: expected a finite number.");
          }
          delta = Number(flags.by.trim());
          if (!Number.isFinite(delta)) {
            throw new Error(`Invalid increment delta ${JSON.stringify(flags.by)}: expected a finite number.`);
          }
        } else if (hasPositional) {
          if (!arg2.trim()) {
            throw new Error(`Invalid increment delta ${JSON.stringify(arg2)}: expected a finite number.`);
          }
          delta = Number(arg2.trim());
          if (!Number.isFinite(delta)) {
            throw new Error(`Invalid increment delta ${JSON.stringify(arg2)}: expected a finite number.`);
          }
        }
        const entry = await server.state.increment(arg1, delta, routing);
        io.stdout(JSON.stringify(entry, null, 2));
        return 0;
      }
      if (sub === "delete") {
        if (!arg1) throw new Error("Usage: andromedus state delete <key>");
        const result = await server.state.delete(arg1, routing);
        io.stdout(JSON.stringify(result, null, 2));
        return 0;
      }
      throw new Error("Unknown state subcommand. Use: get, set, incr, or delete.");
    }

    if (cmd === "queues") {
      const server = requireServerClient(flags, io);
      const shardKey = flagString(flags, "shard");
      const routing = shardKey ? { shardKey } : undefined;
      if (sub === "send") {
        if (!arg1) throw new Error("Usage: andromedus queues send <queue> --payload <json>");
        const payloadRaw = flagString(flags, "payload");
        const payload = payloadRaw ? parseJsonArg(payloadRaw, "--payload") : {};
        const delayRaw = flagString(flags, "delay");
        const delaySeconds = delayRaw ? Number(delayRaw) : undefined;
        const res = await server.queues.send(arg1, payload, {
          ...(routing ?? {}),
          ...(delaySeconds !== undefined ? { delaySeconds } : {}),
        });
        io.stdout(JSON.stringify(res, null, 2));
        return 0;
      }
      if (sub === "dlq") {
        if (!arg1) throw new Error("Usage: andromedus queues dlq <queue>");
        const res = await server.queues.listDeadLetters(arg1, routing);
        io.stdout(JSON.stringify(res, null, 2));
        return 0;
      }
      throw new Error("Unknown queues subcommand. Use: send or dlq.");
    }

    throw new Error(`Unknown command "${cmd}". Run \`andromedus --help\` for usage.`);
  } catch (error) {
    io.stderr(`Error: ${error instanceof Error ? error.message : String(error)}`);
    return 1;
  }
}

function isDirectCliExecution(): boolean {
  if (typeof process === "undefined" || !process.argv[1]) return false;
  try {
    return realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url));
  } catch {
    return resolve(process.argv[1]) === fileURLToPath(import.meta.url);
  }
}

if (isDirectCliExecution()) {
  runCli(process.argv.slice(2)).then((code) => {
    process.exitCode = code;
  });
}
