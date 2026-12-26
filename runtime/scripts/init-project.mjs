// Local bootstrap for a self-hosted Worker. Keep both files on the server.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { writeFileSync, existsSync } from "node:fs";

const site = new URL(process.argv[2] ?? "http://localhost:5173");
if (!["https:", "http:"].includes(site.protocol)) throw Error("Expected a web origin");
const options = { flag: "wx", mode: 0o600 };
if (existsSync(".dev.vars") || existsSync(".env.server")) {
  throw Error("Use an empty directory to avoid changing an existing project");
}
const key = () => randomBytes(32).toString("hex");
const server = key();
const project = {
  id: randomUUID(), slug: "demo", status: "active", tier: "pro", unmetered: true,
  allowedOrigins: [site.origin], signingSecret: key(),
  apiKeys: [{ id: "server", role: "server", keyHash: createHash("sha256").update(server).digest("hex") }],
  authConfig: { mode: "hs256", allowAnonymous: false, scopedTopicPrefixes: ["team:"] },
  shardConfig: { strategy: "auto", shardCount: 3 },
};
writeFileSync(".env.server", "ANDROMEDUS_PROJECT=demo\nANDROMEDUS_SECRET_KEY=" + server + "\n", options);
writeFileSync(".dev.vars", "DURANGO_LIVE_STATIC_PROJECTS_JSON='" + JSON.stringify([project]) + "'\n", options);
console.log("Wrote .dev.vars for the Worker and .env.server for the backend.");
