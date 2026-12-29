import { readFileSync, writeFileSync } from "node:fs";
import type { CliIo } from "./cli.js";
import { projectPath } from "./project.js";
import { migrationPlan } from "./migration-plan.js";
import { SLUG } from "./launch-auth.js";

export async function runMigration(argv: string[], io: CliIo): Promise<number> {
  const flags = new Map<string, string>();
  while (argv.length) {
    const key = argv.shift()!;
    if (key === "--json" || key === "--dry-run") continue;
    const value = argv.shift();
    if (
      !["--from", "--tables", "--map", "--out", "--project"].includes(key) ||
      !value ||
      value.startsWith("--") ||
      flags.has(key)
    )
      throw Error(
        "Use migrate --from export.json --tables tasks [--map users.json --project slug --out import.json].",
      );
    flags.set(key, value);
  }
  const read = (key: string) =>
    JSON.parse(readFileSync(projectPath(io.cwd, flags.get(key)!), "utf8"));
  if (!flags.has("--from") || !flags.has("--tables"))
    throw Error(
      "Specify --from export.json --tables tasks. Only selected rows are included.",
    );
  const mapping = flags.has("--map") ? read("--map") : {};
  const source = read("--from");
  const tables = flags.get("--tables")!.split(",");
  const plan = migrationPlan(source, tables, mapping);
  const out = flags.get("--out"),
    project = flags.get("--project");
  if (out) {
    if (plan.missing.length || !project || !SLUG.test(project))
      throw Error(
        "Map all identities and specify --project with the exact production slug.",
      );
    const selected = Object.fromEntries(
      tables.map((t) => [t, source.tables[t]]),
    );
    writeFileSync(
      projectPath(io.cwd, out),
      JSON.stringify({ project, tables: selected, mapping }, null, 2),
      { flag: "wx", mode: 0o600 },
    );
  }
  io.stdout(
    JSON.stringify({
      dryRun: true,
      uploaded: false,
      rows: plan.count,
      tables,
      missing: plan.missing,
      users: plan.users,
      organizations: plan.organizations,
      out,
      next: out
        ? "Review the private file and import from the owner's handoff page."
        : "Map each user:local or organization:local key to its destination ID. Add --map, --project and --out to prepare a private file.",
    }),
  );
  return 0;
}
