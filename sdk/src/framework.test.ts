import { describe, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { buildFrontend } from "./hosting.js";

const target = {
  url: "https://edge.invalid", project: "preview", publishableKey: "publishable", secretKey: "private-key",
};

function fixture(kind: "next" | "vite" | "start", output?: string) {
  const cwd = mkdtempSync(join(tmpdir(), "framework-test-"));
  function write(file: string, contents: string) {
    const path = join(cwd, file);
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, contents);
  }
  const next = kind === "next";
  const tool = next ? "next" : "vite";
  const pkg = kind === "start" ? "@tanstack/react-start" : tool;
  write("package.json", JSON.stringify({ dependencies: { [pkg]: "*" } }));
  write("node_modules/" + tool + "/package.json", JSON.stringify({ version: "16.0.0" }));
  write(".env.local", "VITE_PROD=value");
  write(".env.production", "NEXT_PUBLIC_PROD=value");
  write(".andromedus/cloud.json", "private");
  write("dist/index.html", "stale");
  write("out/index.html", "stale");
  const fixturePath = next ? "next/dist/bin/next" : "vite/bin/vite.js";
  write("node_modules/" + fixturePath, `
    const fs = require("node:fs");
    const env = process.env;
    if ([".env.local", ".env.production", ".andromedus", "dist", "out"].some(p => fs.existsSync(p))) process.exit(2);
    if (env.ANDROMEDUS_SECRET_KEY || env.VITE_PROD || env.NEXT_PUBLIC_PROD) process.exit(3);
    if (!process.argv.includes(${JSON.stringify(next ? "--webpack" : "andromedus")})) process.exit(4);
    const folder = ${JSON.stringify(output)};
    if (folder) {
      fs.mkdirSync(folder, { recursive: true });
      fs.writeFileSync(folder + "/index.html",
        [env.NEXT_PUBLIC_ANDROMEDUS_URL, env.VITE_ANDROMEDUS_PROJECT, env.VITE_ANDROMEDUS_PUBLISHABLE_KEY].join(","));
    }
  `);
  return cwd;
}

describe("static frontend adapters", () => {
  for (const [kind, dir] of [["vite", "dist"], ["next", "out"], ["start", "dist/client"], ["start", ".output/public"]] as const) {
    test(kind + " builds a clean public " + dir, async () => {
      const cwd = fixture(kind, dir);
      try {
        const assets = await buildFrontend(cwd, target, undefined, [target.secretKey], false);
        expect(assets.files.map(file => file.path)).toEqual(["index.html"]);
        expect([...assets.blobs.values()][0]!.toString()).toBe("https://edge.invalid,preview,publishable");
        expect(readFileSync(join(cwd, "out/index.html"), "utf8")).toBe("stale");
      } finally {
        rmSync(cwd, { recursive: true, force: true });
      }
    });
  }

  for (const kind of ["next", "start"] as const) {
    test(kind + " refuses a server-only build even when stale exports are present", async () => {
      const cwd = fixture(kind);
      try {
        await expect(buildFrontend(cwd, target, undefined, [], false)).rejects.toThrow("SSR requires a server deployment");
      } finally {
        rmSync(cwd, { recursive: true, force: true });
      }
    });
  }
});
