import { gameHost } from "./game-host.js";
import { hostingEnabled, managedProviders } from "./launch-config.js";
import { spawn } from "node:child_process";
import { existsSync, readFileSync, readdirSync, lstatSync } from "node:fs";
import { join, relative } from "node:path";
import type { CliIo } from "./cli.js";
import type { BackendManifest, StageAndLoadResult } from "./dev-functions.js";
import { discoverFunctionFiles, runCodegen } from "./codegen.js";
import { buildFrontend } from "./hosting.js";
import { detectProject, projectPath, readManifest } from "./project.js";
import { validateSchemaCompatibility, type SchemaSnapshot } from "./schema.js";

type Finding = {
  code: string;
  severity: "warning" | "error";
  message: string;
  suggestedFix: string;
  file?: string;
  line?: number;
};
type Check = { id: string; status: "passed" | "failed" | "skipped" };
type Snapshot = (
  cwd: string,
  dir: string,
) => Promise<{ manifest: BackendManifest; loaded: StageAndLoadResult }>;
type Flags = Record<string, string | boolean>;
function applicationTests(cwd: string) {
  const dir = projectPath(cwd, "tests");
  if (!existsSync(dir)) return [];
  return readdirSync(dir, { withFileTypes: true })
    .filter((e) => e.isFile() && /\.test\.(mjs|cjs|js)$/.test(e.name))
    .map((e) => join("tests", e.name))
    .sort();
}
async function runTests(io: CliIo, files: string[], quiet: boolean) {
  return new Promise<boolean>((done) => {
    const env: NodeJS.ProcessEnv = {};
    for (const key of ["PATH", "SystemRoot", "TEMP", "TMPDIR", "LANG"])
      if (process.env[key]) env[key] = process.env[key];
    const bun = !!process.versions.bun;
    const proc = spawn(
      process.execPath,
      [bun ? "test" : "--test", ...files.map((f) => "./" + f)],
      {
        cwd: io.cwd,
        env: { ...env, NODE_ENV: "test" },
        stdio: quiet ? "ignore" : ["ignore", 2, 2],
        signal: io.signal,
        timeout: 120000,
      },
    );
    proc.once("error", () => done(false));
    proc.once("close", (code) => done(code === 0));
  });
}

export async function verifyProject(
  command: string,
  name: string | undefined,
  io: CliIo,
  flags: Flags,
  snapshot: Snapshot,
) {
  const production = command === "production-check";
  const verify = command === "verify" || production;
  const project = detectProject(io.cwd);
  const game = command === "inspect" ? gameHost(io.cwd) : undefined;
  if (game && !project.backend) {
    io.stdout(flags.json ? JSON.stringify({ok: true, command, game}) : [game.next, game.docs].join("\n"));
    return 0;
  }
  const findings: Finding[] = [],
    checks: Check[] = [];
  const report: Record<string, unknown> = {
    command,
    game,
    project,
    checks,
    findings,
  };
  function issue(
    code: string,
    message: string,
    suggestedFix: string,
    file?: string,
    line?: number,
    warn = false,
  ) {
    findings.push({
      code,
      message,
      suggestedFix,
      file,
      line,
      severity: warn ? "warning" : "error",
    });
  }
  function record(id: string, pass: boolean | null) {
    checks.push({
      id,
      status: pass === null ? "skipped" : pass ? "passed" : "failed",
    });
  }
  const tests = applicationTests(io.cwd);
  if (!project.installed)
    issue(
      "SDK_MISSING",
      "The project cannot resolve andromedus.",
      "Install project dependencies.",
      "package.json",
    );
  if (!project.backend)
    issue(
      "BACKEND_MISSING",
      "No backend directory.",
      "Run andromedus init --detect to inspect the project.",
    );
  if (project.backend && command !== "test") {
    const dir = projectPath(io.cwd, project.functionsDir);
    const generated = join(dir, "_generated");
    if (lstatSync(generated, { throwIfNoEntry: false })?.isSymbolicLink())
      throw Error("Refusing a linked _generated directory.");
    let gen = runCodegen(dir, { check: true });
    if (flags.fix && !gen.upToDate) {
      for (const file of gen.files)
        projectPath(io.cwd, relative(io.cwd, join(dir, file)));
      report.fixed = runCodegen(dir).changedFiles;
      gen = runCodegen(dir, { check: true });
    }
    record("codegen", gen.upToDate);
    if (!gen.upToDate)
      issue(
        "STALE_GENERATED_API",
        "Generated types are out of date.",
        "Run andromedus doctor --local --fix.",
        gen.changedFiles[0],
      );
    if (!gen.hasSchema)
      issue(
        "MISSING_SCHEMA",
        "No schema defined.",
        "Add a schema.ts module.",
        project.functionsDir,
      );
    const sources = discoverFunctionFiles(dir);
    const { manifest, loaded } = await snapshot(io.cwd, dir);
    const schema = loaded.schema?.toSnapshot();
    const functions = [
      ...manifest.queries,
      ...manifest.mutations,
      ...manifest.actions,
    ];
    report.tables = manifest.tables;
    report.functions = functions.map(({ path, kind, visibility }) => ({
      path,
      kind,
      visibility,
    }));
    record("modules", !manifest.errors.length && !!schema);
    if (!schema && gen.hasSchema)
      issue(
        "INVALID_SCHEMA",
        "Schema could not be loaded.",
        "Export defineSchema as the default export.",
        "schema.ts",
      );
    for (const error of manifest.errors)
      issue(
        "MODULE_ERROR",
        "Function module failed to load.",
        "Run andromedus dev --once --db :memory: for detailed local diagnostics.",
        error.file,
      );
    if (production && !manifest.errors.length) {
      try {
        const bundle = await (
          await import("./bundle.js")
        ).bundleFunctions(dir, manifest, undefined, loaded.sharedFiles);
        report.functionBundleBytes = Buffer.byteLength(bundle);
        record("hostedFunctions", true);
      } catch {
        record("hostedFunctions", false);
        issue(
          "HOSTED_BUNDLE_FAILED",
          "Cannot build hosted functions.",
          "Check browser-compatible imports and the 768 KiB bundle limit.",
          project.functionsDir,
        );
      }
    }
    if (name) {
      const fn = functions.find((f) => f.path === name);
      if (!fn)
        issue(
          "FUNCTION_MISSING",
          "Function not found.",
          "Choose an exported function from andromedus inspect.",
        );
      else report.function = fn;
    }
    if (flags.baseline !== undefined) {
      if (typeof flags.baseline !== "string" || !schema)
        throw Error(
          "Pass --baseline <schema snapshot JSON> and supply a valid schema.",
        );
      const previous = readManifest(projectPath(io.cwd, flags.baseline));
      const prior = (previous.schema ?? previous) as SchemaSnapshot;
      if (
        !prior?.tables ||
        typeof prior.tables !== "object" ||
        Array.isArray(prior.tables) ||
        prior.version !== 1
      )
        throw Error("Expected a version 1 schema snapshot with a table map.");
      const comparison = validateSchemaCompatibility(prior, schema);
      report.compatibility = comparison;
      record("schemaCompatibility", comparison.safe);
      if (!comparison.safe)
        issue(
          "SCHEMA_CHANGE",
          "The migration requires review.",
          "Backfill or resolve incompatible changes before release.",
        );
    } else if (verify) record("schemaCompatibility", null);
    if (schema && command === "inspect") report.schema = schema;
    for (const f of sources.modules) {
      if (name && !name.startsWith(f.modulePath + ":")) continue;
      const src = readFileSync(join(dir, f.relPath), "utf8");
      const location = relative(io.cwd, join(dir, f.relPath));
      const line = (at: number) => src.slice(0, at).split("\n").length;
      for (const m of src.matchAll(
        /\.query\(\s*["'](\w+)["']\s*\)\s*\.where\(\s*\{\s*(\w+)/g,
      )) {
        const table = schema?.tables[m[1]!];
        if (table && !table.indexes.some((i) => i.fields[0] === m[2]))
          issue(
            "POSSIBLE_SCAN",
            "No leading index found for " + m[1] + "." + m[2] + ".",
            "Review the query plan and consider an index for frequent lookups.",
            location,
            line(m.index),
            true,
          );
      }
      if (production) {
        for (const fn of functions.filter(
          (fn) => fn.visibility === "public" && fn.module === f.modulePath,
        )) {
          const match = new RegExp(
            "export\\s+const\\s+" + fn.name + "\\s*=",
          ).exec(src);
          const body = match
            ? src.slice(match.index).split(/\nexport\s/)[0]!
            : "";
          if (!/requireAccess\s*\(|\.auth\.requireUser\s*\(/.test(body))
            issue(
              "REVIEW_PUBLIC_FUNCTION",
              "No direct identity check detected for " + fn.path + ".",
              "Review public access and enforce authorization in every handler. Indirect guards require manual review.",
              location,
              line(match?.index ?? 0),
              true,
            );
        }
      }
    }
  }
  if (verify || command === "test") {
    const passed = tests.length
      ? await runTests(io, tests, !!flags.json)
      : null;
    report.testFiles = tests;
    record("tests", passed);
    if (passed === null)
      issue(
        "NO_TESTS",
        "No application tests found.",
        "Add tests/*.test.mjs using andromedus/test.",
      );
    if (passed === false)
      issue(
        "TEST_FAILED",
        "Application tests failed.",
        "Run andromedus test for local test output.",
      );
  }
  const cfg = readManifest(join(io.cwd, "andromedus.json"));
  if (verify) {
    if (hostingEnabled(cfg)) {
      try {
        const result = await buildFrontend(
          io.cwd,
          {
            url: "https://verify.invalid",
            project: "verification",
            publishableKey: "and_pub_verification",
            secretKey: "",
          },
          undefined,
          [],
          false,
          io.signal,
        );
        report.build = {
          assets: result.files.length,
          bytes: result.files.reduce((total, f) => total + f.size, 0),
        };
        record("frontend", true);
      } catch {
        record("frontend", false);
        issue(
          "BUILD_FAILED",
          "Static build or asset validation failed.",
          "Run the project build and inspect asset limits and credential handling.",
        );
      }
    } else record("frontend", null);
  }
  if (production) {
    let managed = false;
    try { managed = managedProviders(cfg.auth).length > 0; } catch {}
    if (
      !managed ||
      !["private", "organization", "admin"].includes(cfg.access)
    )
      issue(
        "PUBLIC_ACCESS",
        "This project may allow public or guest access.",
        "Review every read, mutation and file grant before handling private data.",
        "andromedus.json",
        undefined,
        flags.public === true && cfg.access === "public",
      );
    const ignore = join(io.cwd, ".gitignore");
    const rules = existsSync(ignore)
      ? readFileSync(ignore, "utf8").split(/\r?\n/)
      : [];
    if (
      !rules.some((r) => /^\/?\.andromedus\/?$/.test(r)) ||
      !(
        rules.some((r) => /^\/?\.env\*$/.test(r)) ||
        (rules.includes(".env") &&
          rules.some((r) => /^\/?\.env(?:\.local|\.\*)$/.test(r)))
      )
    )
      issue(
        "LOCAL_FILES",
        "Local secrets may enter source control.",
        "Ignore .env* and .andromedus/ and check tracked files.",
        ".gitignore",
      );
    if (!flags.baseline)
      issue(
        "NO_BASELINE",
        "No prior schema supplied.",
        "For upgrades, rerun with --baseline schema.json.",
        undefined,
        undefined,
        true,
      );
    report.hostedFunctionLimits = { cpuMsPerAttempt: 50, responseDeadlineMs: 5000, bundleBytes: 768 * 1024 };
    report.manualReview = [
      "Test cold hosted calls with realistic inputs. Each attempt gets 50 ms of CPU and a 5 second response deadline. Local dev does not enforce these limits.",
      "Confirm authorization and tested account isolation",
      "Confirm owner, allowed origins, identity providers and rotated secrets",
      "Confirm limits, costs, backups, data export and recovery",
      "Inspect the target release and rollback compatibility",
    ];
    report.scope =
      "Local checks only. No production state was queried or changed.";
  }
  const ok =
    !findings.some((f) => f.severity === "error") &&
    !checks.some((c) => c.status === "failed");
  const output = { ok, ...report };
  io.stdout(
    flags.json
      ? JSON.stringify(output)
      : [
          command + " " + (ok ? "passed" : "failed"),
          ...checks.map((c) => c.id + " " + c.status),
          ...findings.map((f) =>
            [f.severity, f.code, f.file, f.line, f.message, f.suggestedFix]
              .filter(Boolean)
              .join(" "),
          ),
          ...(["inspect", "explain"].includes(command)
            ? [JSON.stringify(report.function ?? report, null, 2)]
            : []),
          ...(production
            ? [String(report.scope), ...(report.manualReview as string[])]
            : []),
        ].join("\n"),
  );
  return ok ? 0 : 1;
}
