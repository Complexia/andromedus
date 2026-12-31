// A build can import application code and third party plugins that log to stdout.
// Only pass the CLI's final structured result back on a separate pipe.
import { writeSync } from "node:fs";
import { runCli } from "./cli.js";

// Bun may have loaded a project dotenv file after the parent scrubbed its environment.
delete process.env.ANDROMEDUS_DEPLOY_TOKEN;
// request_owner_approval explicitly promises the browser handoff.
if (process.argv[2] === "launch") process.env.ANDROMEDUS_NO_DURANGO = "1";

const local = process.argv.includes("--start") || process.argv[2] === "start";
const controller = new AbortController();
if (local) {
  process.stdin.once("end", () => controller.abort());
  process.stdin.resume();
}
const code = await runCli(process.argv.slice(2), {
  signal: controller.signal,
  stdout: value => { writeSync(3, value + "\n"); },
  stderr: () => {},
});
if (local) process.stdin.destroy();
process.exitCode = code;
