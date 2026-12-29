import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runCli } from "./cli.js";
import { inspectStorage } from "./inspect-storage.js";

test("inspect storage works before init, skips dependencies and never executes or prints save contents", async () => {
  const cwd = mkdtempSync(join(tmpdir(), "storage-"));
  try {
    mkdirSync(join(cwd, "node_modules"));
    writeFileSync(join(cwd, "node_modules", "ignore.js"), 'localStorage.clear()');
    symlinkSync(join(cwd, "node_modules"), join(cwd, "linked"));
    writeFileSync(join(cwd, "index.html"), `<script>
// localStorage.clear()
const KEY = "campaign-v2"
localStorage.setItem(KEY, "PRIVATE");
window.localStorage.getItem("auth.token")
indexedDB.open("chunks", 1)
const mergeRoster = () => sessionStorage.getItem(variable)
this.disk!.getItem(KEY)
throw Error("never execute")
</script>`);
    const output: string[] = [];
    const io = { cwd, env: {}, fetch: () => { throw Error("unexpected network"); },
      stdout: (line: string) => output.push(line), stderr: () => {} };
    expect(await runCli(["inspect", "storage", "--json"], io)).toBe(0);
    expect(output.join("")).not.toMatch(/PRIVATE|auth.token/);
    const report = JSON.parse(output[0]!);
    expect(report).toMatchObject({ scanned: 1, truncated: false, review: ["index.html"] });
    expect(report.findings.map((f: { key: string | null }) => f.key)).toEqual(["campaign-v2", null, "chunks", null, "campaign-v2"]);
    expect(report.findings[4].store).toBe("storage-like");
    expect(report.findings[0].line).toBe(4);
    expect(await runCli(["inspect", "storage", "--fix"], io)).toBe(1);
    expect(await runCli(["inspect", "storage", "extra"], io)).toBe(1);
    writeFileSync(join(cwd, "too-big.js"), " ".repeat(1024*1024+1));
    expect(inspectStorage(cwd).skipped).toBe(1);
  } finally { rmSync(cwd, { recursive: true, force: true }); }
});
