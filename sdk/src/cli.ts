#!/usr/bin/env node
import { existsSync, readFileSync, realpathSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createClientToken, createLiveServer, type FetchLike } from "./server.js";

const DEFAULT_EDGE_URL = "https://api.andromedus.dev";
const CONSOLE_URL = "https://andromedus.dev/live";
const CLI_VERSION = "0.1.1";

export interface AndromedusConfigFile {
  url?: string;
  project?: string;
}

export interface CliIo {
  stdout: (line: string) => void;
  stderr: (line: string) => void;
  cwd: string;
  env: Record<string, string | undefined>;
  fetch?: FetchLike;
}

interface ParsedArgs {
  positionals: string[];
  flags: Record<string, string | boolean>;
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
        if (next !== undefined && !next.startsWith("-")) {
          flags[key] = next;
          i += 1;
        } else {
          flags[key] = true;
        }
      }
    } else if (token.startsWith("-") && token.length === 2) {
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
      if (mapped !== "help" && mapped !== "version" && next !== undefined && !next.startsWith("-")) {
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

function resolveRuntimeConfig(flags: Record<string, string | boolean>, io: CliIo) {
  const file = loadConfigFile(io.cwd);
  const url = (
    flagString(flags, "url") ??
    io.env.ANDROMEDUS_URL ??
    io.env.DURANGO_LIVE_URL ??
    file?.config.url ??
    DEFAULT_EDGE_URL
  ).replace(/\/+$/, "");

  const project =
    flagString(flags, "project") ??
    io.env.ANDROMEDUS_PROJECT ??
    io.env.DURANGO_LIVE_PROJECT ??
    file?.config.project;

  const secretKey =
    flagString(flags, "secret-key") ??
    io.env.ANDROMEDUS_SECRET_KEY ??
    io.env.DURANGO_LIVE_SECRET_KEY;

  const publishableKey =
    flagString(flags, "publishable-key") ??
    io.env.ANDROMEDUS_PUBLISHABLE_KEY ??
    io.env.DURANGO_LIVE_PUBLISHABLE_KEY;

  return { url, project, secretKey, publishableKey, configPath: file?.path ?? null };
}

function parseJsonArg(raw: string, label: string): unknown {
  try {
    return JSON.parse(raw);
  } catch {
    throw new Error(`Invalid JSON for ${label}.`);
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
      "Commands:",
      "  init [--project <slug>] [--url <url>] [--force]   Create andromedus.json in this project",
      "  status                                            Show resolved project & environment config",
      "  health [--url <url>]                              Ping the Andromedus edge runtime (/healthz)",
      "  console                                           Print the Andromedus web console URL",
      "  token mint --user <id> [--secret <key>]           Mint a signed HS256 client JWT",
      "             [--email <email>] [--name <name>] [--ttl <seconds>]",
      "  publish <topic> --event <name> [--payload <json>] Push a direct realtime delta to subscribers",
      "          [--shard <key>]",
      "  state get <key> [--shard <key>]                   Read a hot DO-SQLite state key",
      "  state set <key> <json> [--ttl-ms <ms>] [--shard <key>]  Write a hot state value",
      "  state incr <key> [--by <n>] [--shard <key>]       Atomically increment a hot state counter",
      "  state delete <key> [--shard <key>]                Delete a hot state key",
      "  queues send <queue> --payload <json> [--delay <sec>] [--shard <key>]",
      "  queues dlq <queue> [--shard <key>]                Inspect dead-letter queue entries",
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

export async function runCli(argv: readonly string[], customIo?: Partial<CliIo>): Promise<number> {
  const io: CliIo = {
    stdout: customIo?.stdout ?? ((line) => process.stdout.write(`${line}\n`)),
    stderr: customIo?.stderr ?? ((line) => process.stderr.write(`${line}\n`)),
    cwd: customIo?.cwd ?? process.cwd(),
    env: customIo?.env ?? process.env,
    fetch: customIo?.fetch,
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
        io.stdout(`  1. Create a project and API keys at ${CONSOLE_URL}`);
        io.stdout("  2. Add to your .env.local:");
        io.stdout(`     ANDROMEDUS_URL=${nextConfig.url}`);
        io.stdout(`     ANDROMEDUS_PROJECT=${nextConfig.project}`);
        io.stdout("     ANDROMEDUS_PUBLISHABLE_KEY=<dl_pub_...>");
        io.stdout("     ANDROMEDUS_SECRET_KEY=<dl_sec_...>");
        io.stdout("  3. Install the SDK: bun add andromedus");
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
      const secret =
        flagString(flags, "secret") ??
        io.env.ANDROMEDUS_JWT_SECRET ??
        io.env.DURANGO_LIVE_JWT_SECRET;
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
        if (!arg1) throw new Error("Usage: andromedus state incr <key> [--by <n>]");
        const byRaw = flagString(flags, "by");
        const delta = byRaw ? Number(byRaw) : 1;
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
