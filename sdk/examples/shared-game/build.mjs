import { build } from "esbuild";
import { copyFile, mkdir, readFile, writeFile } from "node:fs/promises";

const { andromedus } = JSON.parse(await readFile("metaloot.json", "utf8"));
if (!/^[a-z0-9][a-z0-9-]{1,47}$/.test(andromedus?.project ?? "") ||
    !/^(?:and|dl)_pub_[a-f0-9]{32}$/.test(andromedus?.publishableKey ?? "")) {
  throw Error("Configure the public project and publishableKey in metaloot.json. See README.md.");
}
await build({
  entryPoints: ["game.jsx"], bundle: true, minify: true, jsx: "automatic", outfile: "dist/client/game.js",
  define: {
    GAME_PROJECT: JSON.stringify(andromedus.project),
    GAME_PUBLIC_KEY: JSON.stringify(andromedus.publishableKey),
  },
});
await copyFile("index.html", "dist/client/index.html");
await mkdir("dist/worker", { recursive: true });
await writeFile("dist/worker/index.js", "export default { fetch(request, env) { return env.ASSETS.fetch(request) } }");
await writeFile("dist/worker/wrangler.json", JSON.stringify({
  name: "lantern-relay", main: "index.js", compatibility_date: "2026-03-01",
  assets: { directory: "../client", binding: "ASSETS" },
}));
