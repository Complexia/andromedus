import { spawn } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import type { IncomingMessage, ServerResponse } from "node:http";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { LocalDevServer } from "./dev-server.js";
import { fixtureToken } from "./local-identity.js";

export async function installStarter(cwd: string, signal?: AbortSignal) {
  // Only bootstrap the scaffold. Never run package lifecycle scripts.
  const install = (command: string, args: string[]) =>
    new Promise<void>((resolve, reject) => {
      const child = spawn(command, args, {
        cwd,
        signal,
        stdio: ["ignore", 2, 2],
      });
      child.once("error", reject);
      child.once("close", (code) =>
        code === 0
          ? resolve()
          : reject(
              new Error(
                "Dependency installation failed. Install dependencies in the project and retry andromedus start.",
              ),
            ),
      );
    });
  try {
    await install("bun", ["install", "--ignore-scripts"]);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    const args = ["install", "--ignore-scripts", "--no-audit", "--no-fund"];
    if (process.platform === "win32")
      await install("cmd.exe", ["/d", "/c", "npm", ...args]);
    else await install("npm", args);
  }
}

type ViteServer = {
  listen(): Promise<unknown>;
  close(): Promise<void>;
  httpServer: { address(): { port: number } | null };
  middlewares: {
    use(handler: (req: IncomingMessage, res: ServerResponse, next: () => void) => void): void;
  };
};

// This plugin only runs in the loopback Vite development server. No signing
// material enters browser code, a built frontend, or a deployed backend.
function localIdentityPlugins(cwd: string, backend: LocalDevServer) {
  const config = join(cwd, "andromedus.json");
  if (!existsSync(config) || new URL(backend.url).hostname !== "127.0.0.1") return [];
  const { access } = JSON.parse(readFileSync(config, "utf8"));
  if (!["private", "organization", "admin"].includes(access)) return [];
  const prefix = "/__andromedus/identity/";
  return [{
    name: "simulated-user-sessions",
    configureServer(server: ViteServer) {
      server.middlewares.use((req, res, next) => {
        if (!req.url?.startsWith(prefix)) return next();
        const port = server.httpServer.address()?.port;
        const host = "127.0.0.1:" + port;
        res.setHeader("Cache-Control", "no-store");
        if (!port || req.method !== "POST" || req.headers.host !== host ||
            req.headers.origin !== "http://" + host || req.headers["x-andromedus-fixture"] !== "1") {
          res.writeHead(403).end();
          return;
        }
        void fixtureToken(backend.credentials.signingSecret, req.url.slice(prefix.length)).then(
          token => res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({
            token, url: backend.url, project: backend.project, publishableKey: backend.credentials.publishableKey,
          })),
          () => res.writeHead(400).end(),
        );
      });
    },
  }];
}

export function checkStarter(cwd: string) {
  if (
    !existsSync(join(cwd, "index.html")) ||
    !existsSync(join(cwd, "node_modules/vite/package.json"))
  ) {
    throw new Error(
      "Run andromedus start in an installed Vite starter. Install dependencies first.",
    );
  }
}

export async function serveFrontend(
  cwd: string,
  backend: LocalDevServer,
  port?: number,
) {
  // Load Vite from the generated project. The SDK has no Vite runtime dependency.
  const root = join(cwd, "node_modules/vite");
  const pkg = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
  const vite = await import(pathToFileURL(join(root, pkg.main)).href);
  const server: ViteServer = await vite.createServer({
    root: cwd,
    plugins: localIdentityPlugins(cwd, backend),
    logLevel: "silent",
    clearScreen: false,
    define: {
      "import.meta.env.VITE_ANDROMEDUS_URL": JSON.stringify(backend.url),
      "import.meta.env.VITE_ANDROMEDUS_PROJECT": JSON.stringify(
        backend.project,
      ),
      "import.meta.env.VITE_ANDROMEDUS_PUBLISHABLE_KEY": JSON.stringify(
        backend.credentials.publishableKey,
      ),
    },
    server: {
      host: "127.0.0.1",
      port: port ?? 5173,
      strictPort: port !== undefined,
      open: false,
      fs: {
        strict: true,
        allow: [cwd],
        deny: [
          ".env",
          ".env.*",
          "*.{crt,pem}",
          "**/.git/**",
          "**/.andromedus/**",
        ],
      },
      watch: { ignored: ["**/.andromedus/**"] },
    },
  });
  try {
    await server.listen();
    const frontend = "http://127.0.0.1:" + server.httpServer.address()!.port;
    const status = {
      ok: true,
      frontend,
      backend: backend.url,
      database: backend.storageBackend === "json" ? "json" : "sqlite",
      accountRequired: false,
      ready: true,
    };
    if (!(await healthy(status)))
      throw new Error("Local readiness check failed");
    return { status, close: () => server.close() };
  } catch (error) {
    await server.close();
    throw error;
  }
}

export async function healthy(app: { frontend: string; backend: string }) {
  return Promise.all(
    [app.frontend, app.backend + "/healthz"].map(async (url) => {
      try {
        const res = await fetch(url, {
          redirect: "error",
          signal: AbortSignal.timeout(5000),
        });
        await res.body?.cancel();
        return res.ok;
      } catch {
        return false;
      }
    }),
  ).then((results) => results.every(Boolean));
}
