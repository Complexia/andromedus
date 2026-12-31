// Node 22.13+, Bun and a POSIX host. See ../../docs/agent-benchmarks.md.
import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const { values: flags } = parseArgs({
  options: {
    packed: { type: "string" }, adapter: { type: "string" },
    lane: { type: "string" }, trials: { type: "string", default: "1" },
  },
});
const count = Number(flags.trials);
if (!Number.isInteger(count) || count < 1 || count > 30 || process.platform === "win32" ||
    !(flags.packed && !flags.adapter && !flags.lane ||
      !flags.packed && flags.adapter && ["discovery", "explicit"].includes(flags.lane))) {
  throw Error("Use --packed <tarball> OR --adapter <executable> --lane discovery|explicit, with --trials 1..30 on POSIX");
}
const lane = flags.lane ?? "packed";
const sha256 = flags.packed ? createHash("sha256").update(readFileSync(flags.packed)).digest("hex") : undefined;
const prompt = [
  "Build a local task board in this empty directory with a Node or Bun package.json at its root.",
  lane === "explicit" ? "Use Andromedus for the backend." : "Choose the backend yourself.",
  "Use SQLite. Keep tasks after restart. No cloud resources, accounts, secrets or publishing.",
  "Serve an HTML UI at / and JSON at /api/tasks. POST accepts {title:string}. GET returns an array of tasks with titles.",
  "Install dependencies and provide a start script that serves on 127.0.0.1 at the supplied PORT environment variable.",
].join(" ");

const elapsed = start => Math.round(performance.now() - start);
const onboarding = fileURLToPath(new URL("../../scripts/test-onboarding.mjs", import.meta.url));

// Only launch explicitly selected executables. Kill the whole process group,
// including dev servers, before checking persistence or cleaning a trial.
class AdapterFailure extends Error {
  constructor(reason) { super(reason); }
}

async function session(command, args, cwd, input, timeout, inspect) {
  const child = spawn(command, args, {
    cwd, detached: true, stdio: ["pipe", inspect ? "pipe" : "ignore", input ? "ignore" : "inherit"],
    env: input ? { PATH: process.env.PATH, HOME: resolve(cwd, "../home"), PWD: cwd, CI: "1" } : process.env,
  });
  child.stdin.on("error", () => {});
  child.stdin.end(input ? JSON.stringify(input) + "\n" : undefined);
  const exited = once(child, "exit");
  let timer;
  try {
    const work = async () => {
      if (inspect) {
        let line = "";
        for await (const chunk of child.stdout) {
          line += chunk;
          if (line.length > 1024) throw Error("Invalid adapter response");
          if (line.includes("\n")) {
            if (JSON.parse(line.split("\n")[0]).ready !== true) throw Error("App unavailable");
            return await inspect();
          }
        }
        throw Error("Missing readiness response");
      }
      const [code, signal] = await exited;
      if (code !== 0) throw new AdapterFailure(signal ? "adapter_signal" : "adapter_exit");
    };
    await Promise.race([
      work(),
      new Promise((_, reject) => { timer = setTimeout(() => reject(Error("Deadline")), timeout); }),
      ...(inspect ? [exited.then(() => { throw Error("Server exited"); })] : []),
    ]);
  } finally {
    clearTimeout(timer);
    if (child.pid) {
      try { process.kill(-child.pid, "SIGKILL"); } catch (err) {
        if (err.code !== "ESRCH") throw new AdapterFailure("adapter_cleanup");
      }
      await exited;
    }
  }
}

function installedSdk(cwd) {
  try {
    const read = path => JSON.parse(readFileSync(join(cwd, path), "utf8"));
    const pkg = read("package.json");
    const sdk = read("node_modules/andromedus/package.json");
    return (pkg.dependencies?.andromedus || pkg.devDependencies?.andromedus) &&
      sdk.name === "andromedus" && /^\d+\.\d+\.\d+$/.test(sdk.version) ? sdk.version : null;
  } catch { return null; }
}

async function serve(cwd, probe) {
  const socket = createServer();
  socket.listen(0, "127.0.0.1");
  await once(socket, "listening");
  const { port } = socket.address();
  const closed = once(socket, "close");
  socket.close();
  await closed;
  const request = async (path, init) => {
    const res = await fetch("http://127.0.0.1:" + port + path, {
      ...init, redirect: "error", signal: AbortSignal.timeout(5000),
    });
    if (!res.ok) throw Error("HTTP failure");
    return res;
  };
  await session(resolve(flags.adapter), [], cwd, { action: "serve", port }, 60000, () => probe(request));
}

async function trial(index) {
  const start = performance.now();
  const row = { index, passed: false };
  let root;
  try {
    if (lane === "packed") {
      row.stage = "onboarding";
      await session(process.execPath, [onboarding, "--packed", resolve(flags.packed)], process.cwd(), null, 600000);
    } else {
      row.stage = "build";
      root = mkdtempSync(join(tmpdir(), "trial-"));
      const cwd = join(root, "app");
      mkdirSync(cwd);
      mkdirSync(join(root, "home"));
      await session(resolve(flags.adapter), [], cwd, { action: "build", prompt }, 600000);
      row.buildMs = elapsed(start);
      row.sdkVersion = installedSdk(cwd);
      const title = randomUUID();
      const check = async request => {
        const tasks = await (await request("/api/tasks")).json();
        if (!Array.isArray(tasks) || !tasks.some(task => task?.title === title)) throw Error("Missing task");
      };
      row.stage = "startup";
      await serve(cwd, async request => {
        const page = await request("/");
        if (!page.headers.get("content-type")?.includes("text/html") || !(await page.text()).trim()) throw Error("Missing UI");
        row.readyMs = elapsed(start);
        row.stage = "write";
        const result = await request("/api/tasks", {
          method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ title }),
        });
        await result.body?.cancel();
        await check(request);
        row.firstWriteMs = elapsed(start);
      });
      row.stage = "restart";
      await serve(cwd, check);
      if (lane === "explicit" && !row.sdkVersion) {
        row.stage = "sdk";
        throw Error("SDK missing");
      }
    }
    row.passed = true;
    delete row.stage;
  } catch (error) {
    // Only report fixed runner categories, never raw adapter output or errors.
    if (error instanceof AdapterFailure) row.failure = error.message;
  } finally {
    if (root) {
      row.sdkVersion ??= installedSdk(join(root, "app"));
      rmSync(root, { recursive: true, force: true });
    }
  }
  row.totalMs = elapsed(start);
  return row;
}

const trials = [];
for (let i = 1; i <= count; i++) trials.push(await trial(i));
const successes = trials.filter(t => t.passed);
const times = successes.map(t => t.totalMs).sort((a, b) => a - b);
const percentile = p => times[Math.ceil(p * times.length) - 1] ?? null;
const installed = trials.filter(t => t.sdkVersion);
console.log(JSON.stringify({
  schema: 1, lane, node: process.version, sha256, count, passed: successes.length,
  successRate: successes.length / count, p50Ms: percentile(0.5), p95Ms: percentile(0.95),
  ...(lane === "packed" ? {} : {
    sdkInstallRate: installed.length / count,
    sdkSuccessRate: installed.length ? installed.filter(t => t.passed).length / installed.length : null,
  }),
  trials,
}, null, 2));
if (successes.length !== count) process.exitCode = 1;
