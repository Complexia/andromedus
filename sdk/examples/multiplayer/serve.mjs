// Trusted loopback demo. Never expose the development server or this
// token issuer to a public network.
import { createServer } from "node:http";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { startLocalDevServer } from "andromedus/dev";
import { createClientToken } from "andromedus/server";

const cwd = fileURLToPath(new URL(".", import.meta.url));
const host = "127.0.0.1";
const port = Number(process.env.PORT || 3401);
const origin = "http://" + host + ":" + port;
const bundle = await build({
  absWorkingDir: cwd,
  entryPoints: ["app.mjs"],
  bundle: true,
  write: false,
  format: "esm",
});
const assets = new Map([
  ["/", ["text/html", await readFile(cwd + "index.html")]],
  ["/style.css", ["text/css", await readFile(cwd + "style.css")]],
  ["/app.js", ["text/javascript", bundle.outputFiles[0].contents]],
]);
const backend = await startLocalDevServer({
  cwd,
  host,
  port: 0,
  project: "playroom",
  storageBackend: "sqlite",
});
const errors = backend.backend?.getManifest().errors;
if (errors?.length) {
  await backend.close();
  throw Error(errors.map((e) => e.message).join("\n"));
}
const web = createServer(async (req, res) => {
  res.setHeader("cache-control", "no-store");
  try {
    if (req.headers.host !== host + ":" + port) return res.writeHead(403).end();
    const url = new URL(req.url, origin);
    if (req.method === "POST" && url.pathname === "/join" && req.headers.origin === origin) {
      const room = url.searchParams.get("room");
      const seed = req.headers["x-player"];
      if (!room || !/^[a-z0-9-]{1,32}$/.test(room) || !/^[a-f0-9-]{36}$/.test(seed))
        return res.writeHead(400).end();
      const id = createHash("sha256")
        .update(room + ":" + seed)
        .digest("hex")
        .slice(0, 16);
      const topics = ["race", "board"].map((name) => "auth:stream:locked:" + name + "-" + room);
      const token = await createClientToken({
        secret: backend.credentials.signingSecret,
        user: { id },
        claims: { room, topics },
        expiresInSeconds: 3600,
      });
      res.writeHead(200, { "content-type": "application/json" });
      return res.end(
        JSON.stringify({
          id,
          token,
          url: backend.url,
          project: backend.project,
          publishableKey: backend.credentials.publishableKey,
        }),
      );
    }
    const asset = assets.get(url.pathname);
    if (!asset || req.method !== "GET") return res.writeHead(404).end();
    res.writeHead(200, { "content-type": asset[0] + "; charset=utf-8" });
    res.end(asset[1]);
  } catch {
    res.writeHead(500).end();
  }
});
web.on("error", async (error) => {
  await backend.close();
  throw error;
});
web.listen(port, host, () => console.log("Playroom • " + origin));
for (const signal of ["SIGINT", "SIGTERM"])
  process.once(signal, async () => {
    web.close();
    await backend.close();
  });
