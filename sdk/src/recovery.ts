import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";
import { lstatSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join, relative, resolve } from "node:path";
import type { CliIo } from "./cli.js";
import { createDevStorage } from "./dev-storage.js";
import type { AndromedusServer, RecoveryBranch, RecoveryTime } from "./server.js";

type Flags = Record<string, string | boolean>;

function selection(flags: Flags): RecoveryTime {
  if (
    flags.at === undefined &&
    typeof flags.point === "string" &&
    /^[1-9]\d*$/.test(flags.point) &&
    Number.isSafeInteger(Number(flags.point))
  )
    return { point: Number(flags.point) };
  if (
    flags.point === undefined &&
    typeof flags.at === "string" &&
    /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{3})?Z$/.test(flags.at)
  ) {
    const at = Date.parse(flags.at);
    if (Number.isFinite(at) && new Date(at).toISOString() === flags.at.replace(/(\d\d:\d\d:\d\d)Z$/, "$1.000Z"))
      return { at };
  }
  throw new Error("Choose --point <number> or --at <ISO UTC timestamp ending Z>.");
}

function identifier(name: string) {
  if (!/^[A-Za-z_]\w*$/.test(name)) throw new Error("Invalid recovery identifier.");
  return '"' + name + '"';
}

function safeName(value: unknown) {
  if (typeof value !== "string" || !/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$/.test(value))
    throw new Error("Choose a new local --name using letters, numbers, dashes or underscores.");
  return value;
}

function directory(cwd: string, name: string) {
  let parent = cwd;
  for (const folder of [".andromedus", "recovery"]) {
    parent = join(parent, folder);
    if (!lstatSync(parent, { throwIfNoEntry: false })) mkdirSync(parent, { mode: 0o700 });
    if (!lstatSync(parent).isDirectory()) throw new Error("Recovery cannot follow a symlink.");
  }
  const dir = join(parent, name);
  mkdirSync(dir, { mode: 0o700 });
  writeFileSync(join(dir, ".gitignore"), "*\n", { flag: "wx", mode: 0o600 });
  return dir;
}

const MAGIC = Buffer.from("ANDROMEDUS-BACKUP-1");
const MAX_FILE = 4 * 1024 * 1024;

function archiveKey(env: CliIo["env"]) {
  const key = env.ANDROMEDUS_BACKUP_KEY;
  if (!key || !/^[a-f0-9]{64}$/i.test(key))
    throw new Error("Set ANDROMEDUS_BACKUP_KEY to an independent random 32-byte key encoded as hex.");
  return Buffer.from(key, "hex");
}

function archive(io: CliIo, key: Buffer, name: string, hub: string, branch: RecoveryBranch) {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  cipher.setAAD(MAGIC);
  const encrypted = Buffer.concat([cipher.update(JSON.stringify({ hub, branch }), "utf8"), cipher.final()]);
  const file = Buffer.concat([MAGIC, iv, cipher.getAuthTag(), encrypted]);
  if (file.length > MAX_FILE) throw new Error("Recovery archive exceeds 4 MiB.");
  const dir = directory(io.cwd, name);
  const path = join(dir, "backup.andromedus");
  try {
    writeFileSync(path, file, { flag: "wx", mode: 0o600 });
  } catch {
    rmSync(dir, { recursive: true, force: true });
    throw new Error("Could not save the encrypted archive.");
  }
  return {
    project: branch.project,
    hub,
    point: branch.point,
    capturedAt: branch.capturedAt,
    archive: relative(io.cwd, path),
  };
}

function openArchive(io: CliIo, path: string) {
  const key = archiveKey(io.env);
  try {
    const source = resolve(io.cwd, path);
    const stat = lstatSync(source);
    if (!stat.isFile() || stat.size > MAX_FILE || stat.size <= MAGIC.length + 28) throw new Error();
    const raw = readFileSync(source);
    if (!raw.subarray(0, MAGIC.length).equals(MAGIC)) throw new Error();
    const body = raw.subarray(MAGIC.length);
    const cipher = createDecipheriv("aes-256-gcm", key, body.subarray(0, 12));
    cipher.setAAD(MAGIC);
    cipher.setAuthTag(body.subarray(12, 28));
    const plain = Buffer.concat([cipher.update(body.subarray(28)), cipher.final()]);
    return JSON.parse(plain.toString("utf8")) as { hub: string; branch: RecoveryBranch };
  } catch {
    throw new Error("Archive is unavailable, invalid or could not be authenticated.");
  }
}

// Never execute application modules, import into an existing database or
// expose a raw production export on stdout.
async function materialize(cwd: string, name: string, branch: RecoveryBranch) {
  const dir = directory(cwd, name);
  const dbPath = join(dir, "dev.db");
  try {
    writeFileSync(dbPath, "", { flag: "wx", mode: 0o600 });
    const store = await createDevStorage({ dbPath, backend: "sqlite" });
    try {
      const tables = Object.fromEntries(
        branch.schema.tables.map((table) => [
          table.name,
          {
            ...table,
            searchIndexes: table.searchIndexes ?? [],
            vectorIndexes: table.vectorIndexes ?? [],
          },
        ]),
      );
      if (Object.keys(tables).length !== Object.keys(branch.tables).length) throw new Error();
      await store.appRunInTransaction(() => {
        store.appApplySchema({ version: 1, tables });
        for (const table of Object.values(tables)) {
          const rows = branch.tables[table.name]!;
          if (rows.length !== branch.rows[table.name]) throw new Error();
          const columns = ["_id", "_creationTime", ...table.columns.map((c) => c.name)];
          const sql =
            "INSERT INTO " +
            identifier(table.name) +
            " (" +
            columns.map(identifier).join(",") +
            ") VALUES (" +
            columns.map(() => "?").join(",") +
            ")";
          for (const row of rows) {
            if (Object.keys(row).length !== columns.length) throw new Error();
            const params = columns.map((key) => {
              const value = row[key];
              if (
                !Object.hasOwn(row, key) ||
                (value !== null && typeof value !== "string" && typeof value !== "number")
              )
                throw new Error();
              return value;
            });
            store.appSqlMutate(sql, params);
          }
        }
      });
    } finally {
      store.close();
    }
    return relative(cwd, dbPath);
  } catch {
    rmSync(dir, { recursive: true, force: true });
    throw new Error(
      "Recovery branch failed. Check the SQLite backend, schema and row formats. No data was imported into the project.",
    );
  }
}

export async function runRecovery(
  sub: string | undefined,
  flags: Flags,
  io: CliIo,
  server: AndromedusServer | undefined,
  asJson: boolean,
) {
  const confirm = typeof flags.confirm === "string" ? flags.confirm : "";
  if (sub === "restore") {
    if (!confirm || typeof flags.archive !== "string")
      throw new Error("Use --archive <file> --confirm <project-slug> --name <new-branch>.");
    const name = safeName(flags.name);
    const { hub, branch } = openArchive(io, flags.archive);
    if (branch.project !== confirm) throw new Error("Confirmation must match the archived project.");
    const db = await materialize(io.cwd, name, branch);
    io.stdout(
      JSON.stringify(
        { ok: true, project: confirm, hub, point: branch.point, capturedAt: branch.capturedAt, db },
        null,
        asJson ? undefined : 2,
      ),
    );
    return 0;
  }
  if (!server) throw new Error("Recovery requires a server key.");
  const project = new URL(server.baseUrl).pathname.split("/").pop();
  if (flags.confirm !== undefined && (!confirm || confirm !== project))
    throw new Error("Confirmation must match the project slug.");
  const routing = typeof flags.hub === "string" ? { hub: flags.hub } : undefined;
  const run = async () => {
    if (sub === "status") return server.recovery({ action: "status" }, routing);
    if (sub === "plan" || sub === "branch" || sub === "archive") {
      if (sub === "archive" && (!confirm || !flags.point))
        throw new Error("Choose --point and --confirm for an archive.");
      const time = selection(flags);
      if (sub === "plan" || !confirm)
        return { ...(await server.recovery({ action: "plan", ...time }, routing)), dryRun: true };
      const name = safeName(flags.name);
      const key = sub === "archive" ? archiveKey(io.env) : undefined;
      const data = await server.recovery({ action: "branch", ...time, confirm }, routing);
      if (data.project !== project || (time.point && time.point !== data.point))
        throw new Error("Recovery source mismatch.");
      if (key) return archive(io, key, name, routing?.hub ?? "global", data);
      const db = await materialize(io.cwd, name, data);
      return {
        project,
        db,
        point: data.point,
        capturedAt: data.capturedAt,
        applied: data.applied,
        rows: data.rows,
      };
    }
    if (!confirm) throw new Error("Use --confirm <project-slug> to modify recovery settings.");
    if (sub === "schedule") {
      if (typeof flags.hours !== "string" || !/^(?:[1-9]|1[0-9]|2[0-4])$/.test(flags.hours))
        throw new Error("Specify --hours 1 through 24.");
      return server.recovery({ action: "schedule", confirm, hours: Number(flags.hours) }, routing);
    }
    if (sub === "disable" || sub === "checkpoint") return server.recovery({ action: sub, confirm }, routing);
    throw new Error("Use recovery status, schedule, disable, checkpoint, plan, branch, archive or restore.");
  };
  const result = await run();
  io.stdout(JSON.stringify({ ok: true, ...result }, null, asJson ? undefined : 2));
  return 0;
}
