import { lstatSync, readFileSync } from "node:fs";
import { join } from "node:path";

// Hints only. Never execute the build, load credentials or echo manifest values.
export function gameHost(cwd: string) {
  const path = join(cwd, "metaloot.json");
  try {
    const stat = lstatSync(path);
    if (!stat.isFile() || stat.size > 64 * 1024) return;
    const config = JSON.parse(readFileSync(path, "utf8"));
    if (!config || typeof config !== "object" || Array.isArray(config)) return;
    const direct = !!config.andromedus;
    return {
      platform: "Metaloot", provider: "Andromedus", managedBy: "Metaloot",
      profiles: config.profiles === true || config.multiplayer === true,
      directProjectDeclared: direct, verified: false,
      docs: "https://andromedus.dev/games/publishing/metaloot",
      next: "Run metaloot doctor --json locally. " + (direct
        ? "Check the dedicated game origin against your project before publishing."
        : "Metaloot manages player services. No game SDK or local backend is required."),
    };
  } catch { return; }
}
