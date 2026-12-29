import { spawn, type ChildProcess } from "node:child_process";
import { lstatSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { connectLocal } from "./studio-data.js";
import { healthy } from "./local-app.js";

type Status = { frontend: string; backend: string; database: string };
type Instance = { child: ChildProcess; closed: Promise<void>; status?: Status };

function localUrl(value: unknown): value is string {
  return (
    typeof value === "string" && /^http:\/\/127\.0\.0\.1:\d{1,5}$/.test(value)
  );
}

// Only the server operator chooses the initial directory. A session can also
// create one child, which becomes its project for subsequent restarts.
export class LocalSession {
  private app?: Instance;
  private project?: string;
  constructor(private readonly root: string) {}

  get directory() {
    const cwd = this.project ? join(this.root, this.project) : this.root;
    if (this.project && lstatSync(cwd).isSymbolicLink())
      throw new Error("Unexpected project link");
    return cwd;
  }

  connection() {
    if (!this.app?.status) throw new Error("Start the local app first");
    return connectLocal(this.directory, this.app.status.backend);
  }

  async stop() {
    const app = this.app;
    if (app) {
      app.child.stdin?.end();
      const timer = setTimeout(() => app.child.kill("SIGKILL"), 5000);
      try {
        await app.closed;
      } finally {
        clearTimeout(timer);
      }
    }
    return { running: false, ready: false };
  }

  async inspect() {
    const status = this.app?.status;
    if (!status) return { running: !!this.app, ready: false };
    const ready = await healthy(status);
    return {
      ...status,
      accountRequired: false,
      running: this.app?.status === status,
      ready: ready && this.app?.status === status,
    };
  }

  async start(signal: AbortSignal, name?: string) {
    if (this.app || (name && this.project))
      throw new Error("Already running or initialized");
    const entry = fileURLToPath(
      new URL(
        import.meta.url.endsWith(".ts") ? "./mcp-child.ts" : "./mcp-child.js",
        import.meta.url,
      ),
    );
    const cwd = this.directory;
    const args = name ? ["create", name, "--start"] : ["start"];
    // Backend modules and frontend plugins can write arbitrary logs. Only
    // accept the bounded readiness message from the dedicated control pipe.
    const child = spawn(process.execPath, [entry, ...args, "--json"], {
      cwd,
      env: { ...process.env, ANDROMEDUS_DEPLOY_TOKEN: undefined },
      stdio: ["pipe", "ignore", "ignore", "pipe"],
    });
    child.stdin?.on("error", () => {});
    const closed = new Promise<void>((resolve) =>
      child.once("close", () => {
        if (this.app?.child === child) this.app = undefined;
        resolve();
      }),
    );
    const app: Instance = (this.app = { child, closed });
    const pipe = child.stdio[3] as NodeJS.ReadableStream;
    try {
      const status = await new Promise<Status>((resolve, reject) => {
        const abort = () => reject(new Error("Startup failed"));
        const timer = setTimeout(abort, 180_000);
        let buffer = "";
        const cleanup = () => {
          signal.removeEventListener("abort", abort);
          clearTimeout(timer);
        };
        child.on("error", abort);
        pipe.on("error", abort);
        child.once("close", () => {
          cleanup();
          abort();
        });
        signal.addEventListener("abort", abort, { once: true });
        if (signal.aborted) abort();
        pipe.on("data", (chunk) => {
          buffer += chunk.toString();
          if (buffer.length > 4096) {
            pipe.pause();
            abort();
            return;
          }
          if (!buffer.includes("\n")) return;
          pipe.pause();
          try {
            const { ready, frontend, backend, database } = JSON.parse(buffer);
            if (
              ready !== true ||
              !localUrl(frontend) ||
              !localUrl(backend) ||
              (database !== "sqlite" && database !== "json")
            )
              return abort();
            cleanup();
            resolve({ frontend, backend, database });
          } catch {
            abort();
          }
        });
      });
      if (signal.aborted || this.app !== app) throw new Error("Stopped");
      app.status = status;
      if (name) this.project = name;
      return { ...status, ready: true, running: true, accountRequired: false };
    } catch (error) {
      await this.stop();
      throw error;
    }
  }
}
