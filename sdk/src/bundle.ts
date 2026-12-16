import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { resolve } from "node:path";
import { discoverFunctionFiles } from "./codegen.js";
import type { BackendManifest } from "./dev-functions.js";

const NONDETERMINISTIC_RE = /\b(?:Date|Math\.random|crypto|performance)\b/;

/** Build the hosted entrypoint in the user's project. No env values or source maps are embedded. */
export async function bundleFunctions(functionsDir: string, manifest: BackendManifest): Promise<string> {
  const { build } = await import("esbuild");
  const { modules, schemaFile, httpFile } = discoverFunctionFiles(functionsDir);
  const entries = [
    ...manifest.queries,
    ...manifest.mutations,
    ...manifest.actions,
    ...manifest.queues,
    ...manifest.workflows,
  ];
  const imports: string[] = [];
  const registry: string[] = [];
  const deterministicQueries: string[] = [];
  const moduleDeterminism = new Map<string, boolean>();
  const quote = JSON.stringify;
  for (const entry of entries) {
    const [modulePath, exportName] = entry.path.split(":");
    const module = modules.find((m) => m.modulePath === modulePath);
    if (!module) throw new Error(`Function module missing: ${modulePath}`);
    const alias = "handler" + registry.length;
    imports.push(`import { ${quote(exportName)} as ${alias} } from ${quote("./" + module.relPath)};`);
    registry.push(`[${quote(entry.path)}, ${alias}]`);
    if ("kind" in entry && entry.kind === "query") {
      let det = moduleDeterminism.get(module.relPath);
      if (det === undefined) {
        try {
          const src = readFileSync(resolve(functionsDir, module.relPath), "utf8");
          det = !NONDETERMINISTIC_RE.test(src);
        } catch {
          det = false;
        }
        moduleDeterminism.set(module.relPath, det);
      }
      if (det) deterministicQueries.push(quote(entry.path));
    }
  }
  if (httpFile && manifest.httpRoutes.length) {
    imports.push(`import router from ${quote("./" + httpFile)};`);
    registry.push('["@http", router]');
  }
  const extension = import.meta.url.endsWith(".ts") ? ".ts" : ".js";
  const sdkFile = (file: string) => fileURLToPath(new URL("./" + file + extension, import.meta.url));
  const source = [
    'import { WorkerEntrypoint } from "cloudflare:workers";',
    `import { runHosted } from ${quote(sdkFile("hosted"))};`,
    schemaFile ? `import schema from ${quote("./" + schemaFile)};` : "const schema = null;",
    ...imports,
    `const handlers = new Map([${registry.join(",")}]);`,
    `const deterministicQueries = new Set([${deterministicQueries.join(",")}]);`,
    "export default class extends WorkerEntrypoint {",
    "  describe() { return JSON.stringify([...handlers].map(([path, fn]) => [path, fn.kind, fn.visibility])); }",
    "  run(input, database, storage) { return runHosted(handlers, schema, input, database, storage, deterministicQueries); }",
    "}",
  ].join("\n");
  const result = await build({
    stdin: { contents: source, resolveDir: resolve(functionsDir), sourcefile: "functions.js" },
    bundle: true,
    write: false,
    format: "esm",
    platform: "browser",
    target: "es2022",
    external: ["cloudflare:workers"],
    alias: Object.fromEntries(
      ["functions", "server", "schema", "values"].map((file) => ["andromedus/" + file, sdkFile(file)]),
    ),
    logLevel: "silent",
    legalComments: "none",
    minify: true,
  });
  const output = result.outputFiles[0];
  if (!output || output.contents.byteLength > 768 * 1024) throw new Error("Hosted function bundle exceeds 768 KiB.");
  return output.text;
}
