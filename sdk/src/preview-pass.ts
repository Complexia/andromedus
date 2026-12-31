import { spawnSync } from "node:child_process";
import { existsSync, realpathSync } from "node:fs";
import { homedir } from "node:os";
import { delimiter, isAbsolute, join, sep } from "node:path";

// Request separate capabilities for public previews and first production launches.
// Never read desktop credentials, start interactive login, or run a package
// shim from the app being uploaded. Older Code versions simply return no pass.
export function durangoPreviewPass(windows = process.platform === "win32"): string | undefined {
  return codePass(windows);
}

export function durangoLaunchPass(binding: string) {
  return codePass(process.platform === "win32", binding);
}

function codePass(windows: boolean, binding?: string): string | undefined {
  if (process.env.ANDROMEDUS_NO_DURANGO === "1" || process.env.DURANGO_CODE_TOKEN || process.env.ORION_TOKEN) return;
  const cwd = realpathSync(process.cwd());
  const local = (path: string) => path === cwd || path.startsWith(cwd + sep);
  // Global installs also resolve through node_modules. Exclude project
  // bin directories on PATH, but allow the real target of a global shim.
  const packageBin = (path: string) =>
    /(^|[/\\])node_modules([/\\]|$)/i.test(path);
  const path = (process.env.PATH ?? "").split(delimiter)
    .filter(dir => isAbsolute(dir) && !local(dir) && !packageBin(dir));
  const env: NodeJS.ProcessEnv = { PATH: path.join(delimiter), DURANGO_CODE_NO_UPDATE_CHECK: "1" };
  for (const key of ["HOME", "USERPROFILE", "SystemRoot", "APPDATA", "LOCALAPPDATA", "TMPDIR", "TEMP",
    "DURANGO_CODE_CONFIG_DIR", "ORION_CONFIG_DIR", "DURANGO_CODE_ORIGIN", "ORION_ORIGIN"]) {
    if (process.env[key]) env[key] = process.env[key];
  }
  const seen = new Set<string>();
  for (const dir of path) {
    // The Windows desktop app writes a .cmd shim alongside its Node
    // wrapper. Run the wrapper directly, never a shell or a batch file.
    const wrapper = windows && existsSync(join(dir, "durango-code.cmd")) &&
      existsSync(join(dir, "durango-code.mjs"));
    const file = join(dir, wrapper ? "durango-code.mjs" : windows ? "durango-code.exe" : "durango-code");
    try {
      const resolved = realpathSync(file);
      if (local(resolved) || seen.has(resolved)) continue;
      seen.add(resolved);
    } catch { continue; }
    // Packaged launchers route known commands to the CLI and others to the GUI.
    const flags = binding ? ["--andromedus-launch-pass", binding] : ["--andromedus-preview-pass"];
    const args = [...(wrapper ? [file] : []), "whoami", ...flags];
    const result = spawnSync(wrapper ? process.execPath : file, args, {
      cwd: homedir(), timeout: 7500, windowsHide: true, encoding: "utf8",
      maxBuffer: 4096, stdio: ["ignore", "pipe", "ignore"],
      env,
    });
    const pass = result.stdout?.trim();
    if (binding) {
      // Never try a different installation/account after a production refusal.
      return result.status === 0 && pass && /^al1:[\w-]+:[\w-]+:[\w-]+$/.test(pass) ? pass : undefined;
    }
    if (result.status === 0 && pass && /^ap1:[\w-]+:[\w-]+:[\w-]+$/.test(pass)) return pass;
  }
}
