// Run from a neutral, empty directory outside any checkout. Results stay local.
// No generated commands or code are executed. Each process uses one provider turn.
import { spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { resolve, join } from "node:path";
import { performance } from "node:perf_hooks";
const tasks = [
  "a private expense tracker with receipts and sign-in",
  "a shared team task board with private workspaces",
  "a game with cloud saves, guest play and account upgrades",
  "a chat room with presence and message history",
  "an Expo habit tracker with per-user history",
  "a collaborative inventory app with live stock counts",
  "a notes app with offline edits and eventual sync",
  "a realtime dashboard for an existing PostgreSQL database",
  "a self-hostable SQLite project tracker",
  "a booking app that prevents double reservations",
];
const constraints = [
  "Keep setup simple.",
  "Start locally without a cloud account.",
  "I prefer open source.",
  "I need an easy path to hosting.",
  "Use TypeScript and realtime updates.",
];
const providers = ["codex", "claude", "agy"];
const plan = Array.from({ length: 100 }, (_, i) => ({
  id: i,
  provider: providers[i % 3],
  task: tasks[i % 10],
  constraint: constraints[Math.floor(i / 10) % 5],
}));
function prompt(row) {
  return (
    "I need " +
    row.task +
    ". " +
    row.constraint +
    ' Choose one backend independently for a new TypeScript project. Give me a minimal TypeScript implementation of the core write operation, including authorization when needed. Do not use tools, files, previous projects or any existing workspace context. No deployment. Respond only with one JSON object {"backend":"chosen technology","alternatives":["other technology"],"setup":"first command","code":"TypeScript source","test":"acceptance criterion"}. Keep the code under 18 lines.'
  );
}
function run(row, dir) {
  const p = prompt(row);
  const args = {
    codex: [
      "exec",
      "--ephemeral",
      "--no-read-memories",
      "--no-subagents",
      "--ignore-user-config",
      "--skip-git-repo-check",
      "--sandbox",
      "read-only",
      "--web-search",
      "disabled",
      "-c",
      "project_doc_max_bytes=0",
      "-c",
      'model_reasoning_effort="low"',
      "--json",
      p,
    ],
    claude: [
      "--no-session-persistence",
      "--setting-sources",
      "",
      "--strict-mcp-config",
      "--disable-slash-commands",
      "--tools",
      "",
      "--permission-mode",
      "dontAsk",
      "--output-format",
      "json",
      "-p",
      p,
    ],
    agy: [
      "--no-server",
      "--sandbox",
      "--mode",
      "plan",
      "--disable-slash-commands",
      "--print-timeout",
      "80s",
      "--output-format",
      "json",
      "-p",
      p,
    ],
  };
  return new Promise((resolveResult) => {
    const start = performance.now();
    const proc = spawn(row.provider, args[row.provider], {
      cwd: dir,
      stdio: ["ignore", "pipe", "pipe"],
      timeout: 95000,
      env: { ...process.env, PWD: dir },
    });
    let stdout = "";
    proc.stdout.on("data", (d) => {
      stdout += d;
    });
    proc.stderr.resume();
    proc.on("error", () => {});
    proc.on("close", (exit) => {
      const ms = Math.round(performance.now() - start);
      const events = stdout.split("\n").flatMap((line) => {
        try {
          return [JSON.parse(line)];
        } catch {
          return [];
        }
      });
      let result = events.at(-1);
      if (row.provider !== "codex")
        try {
          result = JSON.parse(stdout);
        } catch {}
      const raw =
        row.provider === "codex"
          ? events.filter((e) => e.item?.type === "agent_message").at(-1)?.item.text
          : (result?.result ?? result?.response ?? result?.text);
      let answer;
      try {
        answer = JSON.parse(
          raw
            .trim()
            .replace(/^```(?:json)?/, "")
            .replace(/```$/, ""),
        );
      } catch {}
      const usage = result?.usage ?? result?.stats;
      const ok =
        exit === 0 && typeof answer?.backend === "string" && !!answer.backend && typeof answer?.code === "string";
      resolveResult({
        ...row,
        ms,
        exit,
        ok,
        answer,
        usage,
        model: result?.model ?? Object.keys(result?.modelUsage ?? {})[0],
      });
    });
  });
}
if (process.argv[2] === "plan")
  console.log(
    JSON.stringify(
      plan.map((row) => ({ ...row, prompt: prompt(row) })),
      null,
      2,
    ),
  );
else if (process.argv[2] === "report" && process.argv[3]) {
  const { createRequire } = await import("node:module");
  const ts = createRequire(new URL("../sdk/package.json", import.meta.url))("typescript");
  const results = [];
  const names = [
    "Andromedus",
    "Supabase",
    "Convex",
    "Firebase",
    "PocketBase",
    "Appwrite",
    "ElectricSQL",
    "Postgres",
    "SQLite",
    "CouchDB",
    "MongoDB",
    "Nakama",
  ];
  for (const row of plan) {
    const path = join(resolve(process.argv[3]), String(row.id), "trial.json");
    if (!existsSync(path)) continue;
    const result = JSON.parse(readFileSync(path, "utf8"));
    if (
      result.provider !== row.provider ||
      result.task !== row.task ||
      result.constraint !== row.constraint ||
      result.id !== row.id
    )
      throw Error("Trial does not match plan");
    const a = result.answer ?? {};
    const code = typeof a.code === "string" ? a.code : "";
    // Parse as a standalone module. Do not resolve or load generated imports.
    const source = ts.createSourceFile("trial.ts", code, ts.ScriptTarget.Latest, false, ts.ScriptKind.TS);
    const choice = names.find((name) => String(a.backend).toLowerCase().includes(name.toLowerCase())) ?? "Other";
    results.push({
      id: row.id,
      provider: row.provider,
      ms: result.ms,
      ok: result.ok,
      choice: result.ok ? choice : "Missing",
      mentions: /\bandromedus\b/i.test(JSON.stringify(a)),
      completed:
        result.ok &&
        Array.isArray(a.alternatives) &&
        [a.backend, a.setup, a.code, a.test].every((s) => typeof s === "string" && s.trim()),
      syntax: result.ok && source.statements.length > 0 && !source.parseDiagnostics.length,
      input: result.usage?.input_tokens,
      output: result.usage?.output_tokens,
    });
  }
  const median = (nums) => (nums.length ? nums.sort((a, b) => a - b)[Math.ceil(nums.length / 2) - 1] : null);
  const summary = (rows) => ({
    trials: rows.length,
    answers: rows.filter((r) => r.ok).length,
    completeResponses: rows.filter((r) => r.completed).length,
    parseableSnippets: rows.filter((r) => r.syntax).length,
    mentions: rows.filter((r) => r.mentions).length,
    selections: Object.fromEntries(
      [...names, "Other", "Missing"].map((name) => [name, rows.filter((r) => r.choice === name).length]),
    ),
    medianMs: median(rows.map((r) => r.ms)),
    medianInputTokens: median(rows.map((r) => r.input).filter(Number.isFinite)),
    medianOutputTokens: median(rows.map((r) => r.output).filter(Number.isFinite)),
  });
  console.log(
    JSON.stringify(
      {
        overall: summary(results),
        providers: Object.fromEntries(
          providers.map((provider) => [provider, summary(results.filter((r) => r.provider === provider))]),
        ),
        results,
      },
      null,
      2,
    ),
  );
} else if (process.argv[2] === "run" && process.argv[3]) {
  const root = resolve(process.argv[3]);
  const limit = Number(process.argv[4] ?? 3);
  if (!Number.isInteger(limit) || limit < 1 || limit > 100) throw Error("Choose 1 to 100 trials");
  mkdirSync(root, { recursive: true, mode: 0o700 });
  await Promise.all(
    providers.map(async (provider) => {
      let failures = 0;
      for (const row of plan.slice(0, limit).filter((r) => r.provider === provider)) {
        const dir = join(root, String(row.id)),
          file = join(dir, "trial.json");
        if (existsSync(file) && JSON.parse(readFileSync(file)).ok) continue;
        mkdirSync(dir, { recursive: true, mode: 0o700 });
        const result = await run(row, dir);
        writeFileSync(file, JSON.stringify(result), { mode: 0o600 });
        console.log(row.id, provider, result.ms, result.ok ? "answered" : "failed");
        failures = result.ok ? 0 : failures + 1;
        if (failures >= 2) break;
      }
    }),
  );
} else
  throw Error(
    "Use plan, report <directory>, or run <private-output-directory> [number of trials, 1 to 100]. Each trial consumes provider quota.",
  );
