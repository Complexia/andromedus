import { createHash } from "node:crypto";
import { lstatSync, readFileSync } from "node:fs";
import { join } from "node:path";
import {
  createLiveServer,
  type AndromedusServer,
  type FunctionLogEntry,
} from "./server.js";
import type { LocalDevCredentials } from "./dev-server.js";
import type { BackendManifest } from "./dev-functions.js";
import type { AppQueryResult } from "./dev-storage.js";

const localOnly =
  "Run andromedus start or dev in this directory first. Inspection requires its generated local settings.";

// Ignore shell overrides, remote project configurations and CLI connection flags.
// A local inspector must never borrow a hosted key, even when a shell exports one.
export function connectLocal(cwd: string, expectedBackend?: string) {
  try {
    const config = join(cwd, ".andromedus");
    const credentials = join(config, "local.json");
    const env = join(cwd, ".env.local");
    if (
      !lstatSync(config).isDirectory() ||
      !lstatSync(credentials).isFile() ||
      !lstatSync(env).isFile()
    )
      throw new Error();
    const keys = JSON.parse(
      readFileSync(credentials, "utf8"),
    ) as LocalDevCredentials;
    const block = readFileSync(env, "utf8")
      .replace(/\r\n/g, "\n")
      .match(
        /^# andromedus:start\n# Managed by `andromedus dev` \(local mode\)\n([\s\S]*?)\n# andromedus:end$/m,
      )?.[1];
    const url = block?.match(
      /^ANDROMEDUS_URL=(http:\/\/127\.0\.0\.1:\d{1,5})$/m,
    )?.[1];
    if (
      !url ||
      typeof keys.project !== "string" ||
      (expectedBackend !== undefined && url !== expectedBackend) ||
      !/^[a-z0-9][a-z0-9-]{0,62}$/.test(keys.project) ||
      !/^and_sec_local_[a-f0-9]{48}$/.test(keys.secretKey) ||
      !/^and_pub_local_[a-f0-9]{32}$/.test(keys.publishableKey) ||
      !/^and_jwt_local_[a-f0-9]{48}$/.test(keys.signingSecret) ||
      !block?.split("\n").includes("ANDROMEDUS_PROJECT=" + keys.project) ||
      !block.split("\n").includes("ANDROMEDUS_SECRET_KEY=" + keys.secretKey)
    )
      throw new Error();
    const server = createLiveServer({
      project: keys.project,
      url,
      secretKey: keys.secretKey,
      timeoutMs: 5000,
      fetch: (input, init) => fetch(input, { ...init, redirect: "error" }),
    });
    return {
      server,
      project: keys.project,
      url,
      async request(
        path: "/db/query" | "/fn/query" | "/fn/mutation",
        body: object,
        identity?: string,
      ) {
        const headers: Record<string, string> = {
          "Content-Type": "application/json",
        };
        if (path === "/db/query")
          headers.Authorization = "Bearer " + keys.secretKey;
        else {
          headers["X-Andromedus-Publishable-Key"] = keys.publishableKey;
          if (identity && identity !== "anonymous") {
            const { fixtureToken } = await import("./local-identity.js");
            const jwt = await fixtureToken(keys.signingSecret, identity);
            if (!jwt) throw new Error("Unavailable identity");
            headers.Authorization = "Bearer " + jwt;
          }
        }
        const response = await fetch(server.baseUrl + path, {
          redirect: "error",
          signal: AbortSignal.timeout(5000),
          method: "POST",
          headers,
          body: JSON.stringify(body),
        });
        if (!response.ok) {
          await response.body?.cancel();
          throw new Error("Local request failed");
        }
        return response;
      },
    };
  } catch {
    throw new Error(localOnly);
  }
}

type Connection = ReturnType<typeof connectLocal>;

export async function schemaInfo(server: AndromedusServer) {
  const { version, updatedAt, snapshot, tables } = await server.schema.get();
  const schemas = new Map(
    Object.values(snapshot?.tables ?? {}).map((table) => [table.name, table]),
  );
  return {
    version,
    updatedAt,
    tables: tables.map(({ name, rowCount }) => {
      const table = schemas.get(name);
      return {
        name,
        rowCount,
        columns:
          table?.columns.map(({ name, kind, optional, nullable }) => ({
            name,
            kind,
            optional,
            nullable,
          })) ?? [],
        indexes:
          table?.indexes.map(({ name, fields, unique }) => ({
            name,
            fields,
            unique,
          })) ?? [],
      };
    }),
  };
}

export async function inventory(server: AndromedusServer) {
  const manifest = (await server.fn.manifest()) as unknown as BackendManifest;
  return {
    functions: [
      ...manifest.queries,
      ...manifest.mutations,
      ...manifest.actions,
    ].map(({ path, kind, visibility, argsSchema }) => ({
      path,
      kind,
      visibility,
      args: Object.keys(argsSchema?.properties ?? {}),
    })),
    workflows: manifest.workflows.map((w) => w.name),
    queues: manifest.queues.map((q) => q.name),
    crons: manifest.crons.map((c) => c.name),
    loadErrors: manifest.errors.length,
  };
}

const advice = new Map([
  [
    "unauthorized",
    "Sign in with a valid test identity and check the session token.",
  ],
  ["forbidden", "Verify ownership, organization membership and role checks."],
  ["invalid", "Compare the supplied arguments with the function validators."],
  ["not_found", "Check the function name, record ID and current project."],
  ["conflict", "Reload the current version before retrying the operation."],
  [
    "limit_exceeded",
    "Check the query limit and reduce the size of the request.",
  ],
]);

// Never forward raw error messages, arguments, actor IDs or app-defined error
// codes to MCP. The local dev server calls execution IDs "id", not "traceId".
export function execution(log: FunctionLogEntry) {
  const failed = log.ok === false || log.status === "error";
  const code =
    typeof log.errorCode === "string" && advice.has(log.errorCode)
      ? log.errorCode
      : "internal";
  return {
    id: log.id,
    ts: log.ts,
    // HTTP paths and invalid function names can contain user-controlled parameters.
    path:
      log.kind === "httpAction"
        ? "HTTP route"
        : /^[A-Za-z0-9_/-]+(:[A-Za-z0-9_]+)?$/.test(log.path) &&
            log.path.length <= 160
          ? log.path
          : "Unknown function",
    kind: log.kind,
    durationMs: log.durationMs,
    status: failed ? "error" : "ok",
    ...(failed
      ? {
          code,
          suggestedFix:
            advice.get(code) ??
            "Reproduce with test data and inspect the local handler.",
        }
      : {}),
  };
}

export async function metrics(server: AndromedusServer) {
  const {
    connections,
    subscribedTopics,
    pendingJobs,
    pendingQueueMessages,
    deadLetterMessages,
    activeWorkflows,
    stateEntries,
  } = await server.stats();
  return {
    connections,
    subscribedTopics,
    pendingJobs,
    pendingQueueMessages,
    deadLetterMessages,
    activeWorkflows,
    stateEntries,
  };
}

export async function diagnostics(server: AndromedusServer) {
  const [functions, stats, logs] = await Promise.all([
    inventory(server),
    metrics(server),
    server.fn.logs({ limit: 100 }),
  ]);
  const errors = logs.filter(
    (log) => log.ok === false || log.status === "error",
  );
  return {
    healthy:
      !errors.length && !functions.loadErrors && !stats.deadLetterMessages,
    calls: logs.length,
    failures: errors.length,
    loadErrors: functions.loadErrors,
    deadLetters: stats.deadLetterMessages,
    recentFailures: errors.slice(0, 10).map(execution),
  };
}

function topicKey(topic: string) {
  return createHash("sha256").update(topic).digest("hex");
}

export async function presenceSessions(server: AndromedusServer, key: string) {
  const { topics } = await server.stats();
  const topic = Object.keys(topics).find((t) => topicKey(t) === key);
  if (!topic) return { sessions: [] };
  const peers = await server.presence(topic);
  return {
    sessions: peers.slice(0, 100).map((peer) => ({
      connection: topicKey(peer.id).slice(0, 10),
      signedIn: !!peer.userId,
      updatedAt: peer.updatedAt,
    })),
  };
}

export async function snapshot({ server, project }: Connection) {
  const [stats, schema, functions, calls, history, jobs, files] =
    await Promise.all([
      server.stats(),
      schemaInfo(server),
      inventory(server),
      server.fn.logs({ limit: 100 }),
      server.schema.history(20),
      server.scheduler.list({ limit: 50 }),
      server.storage.list({ limit: 50 }),
    ]);
  const {
    connections,
    subscribedTopics,
    pendingJobs,
    pendingQueueMessages,
    deadLetterMessages,
    activeWorkflows,
    stateEntries,
  } = stats;
  return {
    project,
    schema,
    ...functions,
    connections,
    subscribedTopics,
    pendingJobs,
    pendingQueueMessages,
    deadLetterMessages,
    activeWorkflows,
    stateEntries,
    calls: calls.map(execution),
    subscriptions: Object.values(stats.topics).reduce(
      (total, n) => total + n,
      0,
    ),
    topics: Object.entries(stats.topics)
      .sort((a, b) => b[1] - a[1])
      .slice(0, 100)
      .map(([topic, connections]) => ({
        key: topicKey(topic),
        topic: maskField("", topic),
        connections,
      })),
    history: history.map(
      ({ version, appliedAt, level, warnings, statements }) => ({
        version,
        appliedAt,
        level,
        warnings: warnings.length,
        statements: statements.length,
      }),
    ),
    jobs: jobs.map(({ name, status, runAt, attempts }) => ({
      name,
      status,
      runAt,
      attempts,
    })),
    files: files.map(
      ({ storageId, contentType, sizeBytes, access, createdAt }) => ({
        storageId,
        contentType,
        sizeBytes,
        access,
        createdAt,
      }),
    ),
  };
}

function maskField(field: string, value: unknown) {
  if (
    /password|passwd|credential|token|secret|api.?key|session|authorization|cookie|private.?key/i.test(
      field,
    )
  )
    return "[hidden]";
  if (
    typeof value === "string" &&
    /and_(?:sec|jwt|pub)_|Bearer\s|BEGIN .*PRIVATE KEY/i.test(value)
  )
    return "[hidden]";
  return value;
}

export async function tablePage(
  local: Connection,
  table: string,
  cursor: string | null,
) {
  if (
    !/^[a-zA-Z][a-zA-Z0-9_]{0,62}$/.test(table) ||
    (cursor && cursor.length > 2048)
  )
    throw new Error();
  const schema = await local.server.schema.get();
  if (!schema.tables.some((t) => t.name === table)) throw new Error();
  const response = await local.request("/db/query", {
    table,
    cursor,
    limit: 25,
    order: { direction: "desc" },
  });
  const { items, nextCursor } = (await response.json()) as AppQueryResult;
  return {
    nextCursor,
    rows: items.map((row) =>
      Object.fromEntries(
        Object.entries(row).map(([key, value]) => {
          const field = maskField(key, value);
          const text =
            typeof field === "string"
              ? field
              : JSON.stringify(field, maskField);
          return [key, text.length > 512 ? text.slice(0, 512) + "…" : text];
        }),
      ),
    ),
  };
}
