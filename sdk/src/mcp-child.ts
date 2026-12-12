// A build can import application code and third party plugins that log to stdout.
// Only pass the CLI's final structured result back on a separate pipe.
import { writeSync } from "node:fs";
import { runCli } from "./cli.js";

const code = await runCli(process.argv.slice(2), {
  stdout: value => { writeSync(3, value + "\n"); },
  stderr: () => {},
});
process.exitCode = code;
