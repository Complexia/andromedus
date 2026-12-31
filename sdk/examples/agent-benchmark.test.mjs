import { expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const runner = fileURLToPath(new URL("./agent-benchmark.mjs", import.meta.url));

// Protocol fixture only. No model, provider or external service.
function run(lane, persist = true, buildExit = 0) {
  const root = mkdtempSync(join(tmpdir(), "adapter-"));
  const path = join(root, "fixture.mjs");
  try {
    writeFileSync(path, `#!/usr/bin/env node
import { readFileSync, writeFileSync, existsSync, mkdirSync } from "node:fs";
import { createServer } from "node:http";
const request = JSON.parse(readFileSync(0, "utf8"));
if (request.action === "build") {
  if (/andromedus/i.test(JSON.stringify(request)) !== ${lane === "explicit"}) process.exit(1);
  if (process.env.ADAPTER_LEAK || existsSync("package.json")) process.exit(2);
  writeFileSync(1, "fixture-private-output");
  writeFileSync("package.json", JSON.stringify({dependencies:{andromedus:"0.0.0"}}));
  mkdirSync("node_modules/andromedus", {recursive:true});
  writeFileSync("node_modules/andromedus/package.json", JSON.stringify({name:"andromedus",version:"0.0.0"}));
  process.exit(${buildExit}); // All fixture writes are synchronous.
} else {
  const tasks = ${persist} && existsSync("tasks") ? JSON.parse(readFileSync("tasks")) : [];
  createServer(async (req, res) => {
    if (req.url === "/") return res.writeHead(200, {"Content-Type":"text/html"}).end("<h1>Tasks</h1>");
    if (req.method === "POST") {
      let text = "";
      for await (const chunk of req) text += chunk;
      tasks.push(JSON.parse(text));
      writeFileSync("tasks", JSON.stringify(tasks));
    }
    res.writeHead(200, {"Content-Type":"application/json"}).end(JSON.stringify(tasks));
  }).listen(request.port, "127.0.0.1", () => console.log(JSON.stringify({ready:true})));
}
`, { mode: 0o700 });
    const child = spawnSync("node", [runner, "--adapter", path, "--lane", lane, "--trials", "2"], {
      encoding: "utf8", timeout: 20000, env: { ...process.env, ADAPTER_LEAK: "private" },
    });
    expect(child.error).toBeUndefined();
    expect(child.stderr).toBe("");
    expect(child.stdout).not.toContain("fixture-private-output");
    return { status: child.status, report: JSON.parse(child.stdout) };
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

test("blind trials start clean and grade writes across fresh server processes", () => {
  const { status, report } = run("discovery");
  expect(status).toBe(0);
  expect(report).toMatchObject({ count: 2, passed: 2, successRate: 1, sdkInstallRate: 1, sdkSuccessRate: 1 });
  expect(report.p95Ms).toBeGreaterThanOrEqual(report.p50Ms);
  expect(report.trials[0].firstWriteMs).toBeGreaterThanOrEqual(report.trials[0].readyMs);
}, 25000);

test("explicit trials fail without persistent reads and keep the failed attempts", () => {
  const { status, report } = run("explicit", false);
  expect(status).toBe(1);
  expect(report).toMatchObject({ count: 2, passed: 0, successRate: 0, sdkInstallRate: 1, sdkSuccessRate: 0, p95Ms: null });
  expect(report.trials).toMatchObject([{ stage: "restart" }, { stage: "restart" }]);
}, 25000);

test("an unsuccessful adapter exit after installation is still a failed build", () => {
  const { status, report } = run("explicit", true, 1);
  expect(status).toBe(1);
  expect(report).toMatchObject({ passed: 0, sdkInstallRate: 1 });
  expect(report.trials).toEqual([1, 2].map(index => expect.objectContaining({
    index, stage: "build", failure: "adapter_exit", passed: false,
  })));
}, 25000);
