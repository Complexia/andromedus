// Node 22.13+ and Bun. Test a release candidate tarball or a real registry version.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";

const [, , mode, spec] = process.argv;
const published = mode === "--published";
if (
  published
    ? !/^(latest|\d+\.\d+\.\d+)$/.test(spec)
    : mode !== "--packed" || !spec
) {
  throw Error("Expected --packed <tarball> or --published <version|latest>");
}
const root = mkdtempSync(join(tmpdir(), "andromedus-onboarding-"));
const app = join(root, "taskboard");
const cli = join(root, "node_modules/andromedus/dist/cli.js");
const run = (cwd, ...args) =>
  execFileSync(args[0], args.slice(1), {
    cwd,
    encoding: "utf8",
    timeout: 120000,
  });
function install(cwd, manifest) {
  manifest.dependencies.andromedus = published ? spec : "file:" + resolve(spec);
  writeFileSync(join(cwd, "package.json"), JSON.stringify(manifest));
  run(cwd, "bun", "install", "--ignore-scripts");
}
async function session(cwd, args, test) {
  const child = spawn(process.execPath, [cli, ...args], {
    cwd,
    stdio: ["pipe", "pipe", "inherit"],
  });
  const closed = once(child, "close");
  const timer = setTimeout(() => child.kill("SIGKILL"), 180000);
  const lines = createInterface({ input: child.stdout })[
    Symbol.asyncIterator
  ]();
  const read = async () => {
    const { value } = await lines.next();
    assert(value, "Missing CLI response");
    assert(!/secretKey|publishableKey|claimToken|accessToken/i.test(value));
    return JSON.parse(value);
  };
  try {
    await test(read, (frame) =>
      child.stdin.write(JSON.stringify({ jsonrpc: "2.0", ...frame }) + "\n"),
    );
  } finally {
    if (args[0] === "mcp") child.stdin.end();
    else child.kill("SIGTERM");
    // Vite can handle SIGTERM directly and exit with 128 + 15.
    try {
      const [code] = await closed;
      assert(code === 0 || (args[0] !== "mcp" && code === 143));
    } finally {
      clearTimeout(timer);
    }
  }
}
const fn = (method, kind, args) =>
  run(
    app,
    process.execPath,
    cli,
    "fn",
    "run",
    "tasks:" + method,
    JSON.stringify({ roomId: "demo", ...args }),
    "--kind",
    kind,
    "--json",
  );
async function verify({ ready, frontend, backend, database, accountRequired }) {
  assert.equal(ready, true);
  assert.equal(accountRequired, false);
  assert.equal(database, "sqlite");
  for (const url of [frontend, backend])
    assert.match(url, /^http:\/\/127\.0\.0\.1:\d+$/);
  assert((await fetch(backend + "/healthz")).ok);
  assert.match(
    await (await fetch(frontend + "/app.jsx")).text(),
    /useLiveQuery/,
  );
  for (const file of [".env.local", ".andromedus/local.json"]) {
    assert(!(await fetch(frontend + "/" + file)).ok);
  }
}

// Keep the backend outside the installer tree. Bun's main thread can
// resolve a cached package even when a fresh Compute worker cannot.
function verifyExternalCompute() {
  const backend = mkdtempSync(join(tmpdir(), "andromedus-external-"));
  try {
    cpSync(join(root, "node_modules/andromedus/examples/lap-replay"), backend, { recursive: true });
    const script = join(root, "external.mjs");
    writeFileSync(script, `
      import assert from "node:assert/strict";
      import { startLocalDevServer } from "andromedus/dev";
      import { createLiveServer } from "andromedus/server";
      const dev = await startLocalDevServer({ cwd: process.argv[2], port: 0, tickIntervalMs: 0 });
      try {
        const api = createLiveServer({ url: dev.url, project: dev.project, secretKey: dev.credentials.secretKey });
        const inputs = "110002110010".repeat(403).slice(0, 4829);
        assert.equal((await api.fn.compute("race:simulate", { inputs })).ticks, 4829);
      } finally {
        await dev.close();
      }
    `);
    run(root, "bun", script, backend);
    run(root, process.execPath, script, backend);
    const report = JSON.parse(run(backend, "bun", cli, "init", "--detect", "--json"));
    assert.equal(report.project.installed, false);
  } finally {
    rmSync(backend, { recursive: true, force: true });
  }
}

try {
  install(root, { private: true, dependencies: {} });
  if (!published) verifyExternalCompute();
  if (!published && process.argv[4] === "--templates") {
    const { templates } = JSON.parse(
      run(root, process.execPath, cli, "templates", "--json"),
    );
    assert.equal(new Set(templates.map((template) => template.id)).size, 10);
    for (const { id, access } of [
      ...templates,
      { id: "default", access: "private" },
    ]) {
      const cwd = join(root, id);
      run(
        root,
        process.execPath,
        cli,
        "create",
        id,
        ...(id === "default" ? [] : ["--template", id]),
      );
      install(cwd, JSON.parse(readFileSync(join(cwd, "package.json"), "utf8")));
      const report = JSON.parse(
        run(cwd, process.execPath, cli, "production-check", "--json"),
      );
      assert.equal(report.project.access, access);
      if (!published || report.hostedFunctionLimits) {
        assert.equal(report.hostedFunctionLimits.cpuMsPerAttempt, 50);
        assert.equal(report.hostedFunctionLimits.responseDeadlineMs, 5000);
      }
      assert(
        report.ok && report.functionBundleBytes > 0 && report.build.assets > 0,
      );
      assert.equal(report.testFiles.length, id === "default" ? 1 : 2);
      console.log("Verified", id);
    }
  } else {
    const args = ["create", "taskboard"];
    const version = run(root, process.execPath, cli, "--version")
      .trim()
      .split(".")
      .map(Number);
    if (version[0] > 0 || version[1] >= 12) args.push("--access", "public");
    if (published) args.push("--start");
    else {
      run(root, process.execPath, cli, ...args);
      install(app, JSON.parse(readFileSync(join(app, "package.json"), "utf8")));
      args.splice(0, args.length, "start");
    }
    await session(
      published ? root : app,
      [...args, "--json", ...process.argv.slice(4)],
      async (read) => {
        const status = await read();
        assert(status.ok);
        await verify(status);
        assert.match(
          readFileSync(join(app, "AGENTS.md"), "utf8"),
          /bun run dev/,
        );
        fn("create", "mutation", { title: "Onboarding" });
        assert.match(fn("list", "query", {}), /Onboarding/);
      },
    );
    let last;
    await session(app, ["mcp", "--allow-local"], async (read, send) => {
      send({
        method: "initialize",
        id: 1,
        params: { protocolVersion: "2025-11-25" },
      });
      assert((await read()).result.capabilities.tools);
      send({ method: "notifications/initialized" });
      let id = 1;
      async function tool(name) {
        send({
          id: ++id,
          method: "tools/call",
          params: { name, arguments: {} },
        });
        const response = await read();
        assert.equal(response.id, id);
        assert(!response.result.isError, name);
        return JSON.parse(response.result.content[0].text);
      }
      await verify(await tool("start_local"));
      assert.match(fn("list", "query", {}), /Onboarding/);
      assert((await tool("inspect_local")).ready);
      assert(!(await tool("stop_local")).running);
      assert(!(await tool("inspect_local")).running);
      last = await tool("start_local");
      await verify(last);
    });
    for (const url of [last.frontend, last.backend]) {
      await assert.rejects(fetch(url, { signal: AbortSignal.timeout(2000) }));
    }
    console.log(
      "Passed local startup, writes, persistence, MCP lifecycle and disconnect cleanup.",
    );
  }
} finally {
  rmSync(root, { recursive: true, force: true });
}
