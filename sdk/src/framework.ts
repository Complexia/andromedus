import { spawn } from "node:child_process";
import {
  copyFileSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readdirSync,
  readFileSync, realpathSync, rmSync, symlinkSync,
} from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join, relative, resolve, sep } from "node:path";
import type { AppTarget } from "./hosting.js";

type Framework = "Next.js" | "TanStack Start" | "Vite";

function framework(cwd: string): Framework {
  const file = join(cwd, "package.json");
  if (!existsSync(file)) throw new Error("No package.json found. Pass --out <built-directory> for static files.");
  const pkg = JSON.parse(readFileSync(file, "utf8"));
  const deps = { ...pkg.dependencies, ...pkg.devDependencies };
  if (deps.next) return "Next.js";
  if (deps["@tanstack/react-start"] || deps["@tanstack/solid-start"]) return "TanStack Start";
  return "Vite";
}

// Frameworks load .env*, including .env.local, even with an explicit build
// mode. Build a disposable copy with no local deployment state or stale output.
// Build scripts and installed dependencies are trusted local project code.
function copySources(cwd: string, dest: string) {
  let count = 0;
  let total = 0;
  function copy(source: string, target: string, depth: number) {
    for (const entry of readdirSync(source, { withFileTypes: true })) {
      const name = entry.name;
      if (name.startsWith(".") || name === "node_modules" || /\.(pem|key|p12|db|sqlite3?|env)$/i.test(name)) continue;
      if (depth === 0 && ["dist", "out", "build", "coverage"].includes(name)) continue;
      const path = join(source, name);
      if (resolve(path) === resolve(dest)) continue;
      if (entry.isSymbolicLink() || !entry.isDirectory() && !entry.isFile()) {
        throw new Error("Unsupported source path " + relative(cwd, path) + ". Pass --out for a prebuilt app.");
      }
      if (++count > 20_000 || depth > 40) throw new Error("Too many source files. Pass --out for a prebuilt app.");
      if (entry.isDirectory()) {
        mkdirSync(join(target, name));
        copy(path, join(target, name), depth + 1);
      } else {
        total += lstatSync(path).size;
        if (total > 256 * 1024 ** 2) throw new Error("Source exceeds 256 MiB. Pass --out for a prebuilt app.");
        copyFileSync(path, join(target, name));
      }
    }
  }
  copy(cwd, dest, 0);
}

export async function withStaticBuild<T>(
  cwd: string, target: AppTarget, signal: AbortSignal | undefined, collect: (dir: string) => T,
): Promise<T> {
  const type = framework(cwd);
  const next = type === "Next.js";
  const tool = next ? "next" : "vite";
  const local = createRequire(resolve(cwd, "package.json"));
  let manifest: string;
  try {
    manifest = local.resolve(tool + "/package.json");
  } catch {
    throw new Error("Install the project's " + type + " dependencies or pass --out <built-directory>.");
  }
  const depRoot = local.resolve.paths(tool)?.find(dir => existsSync(join(dir, tool, "package.json")));
  if (!depRoot) throw new Error("Cannot locate node_modules. Pass --out for a prebuilt app.");
  const cli = join(dirname(manifest), next ? "dist/bin/next" : "bin/vite.js");
  const args = [cli, "build"];
  if (next) {
    // Next 16 defaults to Turbopack which disallows dependencies linked from outside the build root.
    if (parseInt(JSON.parse(readFileSync(manifest, "utf8")).version, 10) >= 16) args.push("--webpack");
  } else {
    args.push("--mode", "andromedus");
    if (type === "Vite") args.push("--outDir", "dist");
  }
  const env: Record<string, string> = { NODE_ENV: "production", NEXT_TELEMETRY_DISABLED: "1", CI: "1" };
  for (const name of ["PATH", "SystemRoot", "TMPDIR", "TEMP", "LANG"]) {
    if (process.env[name]) env[name] = process.env[name]!;
  }
  for (const prefix of ["VITE_", "NEXT_PUBLIC_", "EXPO_PUBLIC_", "PUBLIC_"]) {
    env[prefix + "ANDROMEDUS_URL"] = target.url;
    env[prefix + "ANDROMEDUS_PROJECT"] = target.project;
    env[prefix + "ANDROMEDUS_PUBLISHABLE_KEY"] = target.publishableKey;
  }
  const work = mkdtempSync(join(tmpdir(), "andromedus-build-"));
  try {
    env.HOME = env.USERPROFILE = work;
    copySources(cwd, work);
    symlinkSync(realpathSync(depRoot), join(work, "node_modules"), process.platform === "win32" ? "junction" : "dir");
    await new Promise<void>((done, fail) => {
      const proc = spawn(process.execPath, args, {
        cwd: work, env, stdio: ["ignore", "ignore", "inherit"], signal, timeout: 180000,
      });
      proc.once("error", fail);
      proc.once("exit", code => code === 0 ? done() : fail(new Error(type + " build failed. Check build errors above.")));
    });
    const outputs = next ? ["out"] : type === "Vite" ? ["dist"] : ["dist/client", ".output/public"];
    for (const name of outputs) {
      const dir = join(work, name);
      if (!existsSync(join(dir, "index.html"))) continue;
      if (relative(realpathSync(work), realpathSync(dir)).split(sep)[0] === "..") {
        throw new Error("Build output must stay inside the build directory.");
      }
      return collect(dir);
    }
    const hint = next ? 'Configure output: "export" in next.config.' :
      type === "TanStack Start" ? "Enable prerendering in tanstackStart and generate a static index.html." : "Generate dist/index.html.";
    throw new Error(type + " did not produce a static app. " + hint + " SSR requires a server deployment.");
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}
