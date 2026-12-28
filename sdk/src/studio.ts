import { randomBytes } from "node:crypto";
import { createServer } from "node:http";
import type { CliIo } from "./cli.js";
import {
  connectLocal,
  presenceSessions,
  snapshot,
  tablePage,
} from "./studio-data.js";
import { studioPage } from "./studio-page.js";

export async function startStudio(cwd: string, port = 0) {
  const local = connectLocal(cwd);
  try {
    await local.server.stats();
  } catch {
    throw new Error(
      "Cannot reach the local backend. Keep andromedus start or dev running in another terminal.",
    );
  }
  const token = randomBytes(32).toString("hex");
  let host: string;
  const server = createServer(async (req, res) => {
    const deny = (status: number) => res.writeHead(status).end();
    res.setHeader("Cache-Control", "no-store");
    res.setHeader("X-Content-Type-Options", "nosniff");
    res.setHeader("Referrer-Policy", "no-referrer");
    res.setHeader("Cross-Origin-Resource-Policy", "same-origin");
    if (req.method !== "GET") return deny(405);
    if (
      req.headers.host !== host ||
      (req.headers.origin && req.headers.origin !== "http://" + host)
    )
      return deny(403);
    if (req.url === "/") {
      const nonce = randomBytes(18).toString("base64");
      res.setHeader(
        "Content-Security-Policy",
        "default-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'; connect-src 'self'; script-src 'nonce-" +
          nonce +
          "'; style-src 'nonce-" +
          nonce +
          "'",
      );
      res.setHeader("Content-Type", "text/html; charset=utf-8");
      res.end(studioPage(nonce));
      return;
    }
    if (req.headers.authorization !== "Bearer " + token) return deny(403);
    res.setHeader("Content-Type", "application/json");
    try {
      const url = new URL(req.url!, "http://" + host);
      if (url.pathname === "/api/overview")
        res.end(JSON.stringify(await snapshot(local)));
      else if (url.pathname === "/api/presence") {
        res.end(
          JSON.stringify(
            await presenceSessions(
              local.server,
              url.searchParams.get("key") ?? "",
            ),
          ),
        );
      } else if (url.pathname === "/api/rows") {
        res.end(
          JSON.stringify(
            await tablePage(
              local,
              url.searchParams.get("table") ?? "",
              url.searchParams.get("cursor"),
            ),
          ),
        );
      } else deny(404);
    } catch {
      // Never echo backend errors or project paths to the browser.
      deny(502);
    }
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, "127.0.0.1", () => {
      server.off("error", reject);
      const address = server.address();
      if (!address || typeof address === "string")
        return reject(new Error("No local address"));
      host = "127.0.0.1:" + address.port;
      resolve();
    });
  });
  return {
    url: "http://" + host! + "/#" + token,
    close: () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve());
        server.closeAllConnections?.();
      }),
  };
}

export async function runStudio(
  flags: Record<string, string | boolean>,
  io: CliIo,
  waitForShutdown: (signal?: AbortSignal) => Promise<void>,
) {
  const port = flags.port ?? "0";
  if (
    Object.keys(flags).some((key) => key !== "json" && key !== "port") ||
    typeof port !== "string" ||
    !/^\d{1,5}$/.test(port) ||
    Number(port) > 65535
  )
    throw new Error("Usage: andromedus studio [--port 0-65535] [--json]");
  const studio = await startStudio(io.cwd, Number(port));
  try {
    io.stdout(
      flags.json
        ? JSON.stringify({
            ok: true,
            url: studio.url,
            readOnly: true,
            private: true,
          })
        : "Open Andromedus Studio locally (private link, do not share):\n" +
            studio.url +
            "\nPress Ctrl+C to close Studio.",
    );
    await waitForShutdown(io.signal);
    return 0;
  } finally {
    await studio.close();
  }
}
