import { buildLiveWebSocketUrl } from "./client.js";
import {
  validateRoutes,
  type StreamMeasurement,
  type StreamProbeTicket,
} from "./stream-placement.js";
import {
  WS_SUBPROTOCOL_AUTH_PREFIX,
  WS_SUBPROTOCOL_PK_PREFIX,
  WS_SUBPROTOCOL_V1,
  type WebSocketConstructor,
  type WebSocketLike,
} from "./types.js";

/** Probe warm round trips on the same transport as gameplay, excluding setup.
 * Failed routes are omitted. Keep the project origin in trusted app config. */
export async function measureStreamRoutes(
  options: {
    url: string;
    project: string;
    publishableKey: string;
    WebSocket?: WebSocketConstructor;
    timeoutMs?: number;
  },
  tickets: readonly StreamProbeTicket[],
): Promise<StreamMeasurement[]> {
  validateRoutes(tickets);
  const Socket = options.WebSocket ?? globalThis.WebSocket;
  const timeout = options.timeoutMs ?? 5000;
  if (
    !Socket ||
    !Number.isFinite(timeout) ||
    timeout < 1 ||
    timeout > 30_000 ||
    tickets.some((t) => t.probe !== true || !t.token)
  )
    throw new Error("Invalid stream probe configuration.");
  const results = await Promise.all(
    tickets.map(
      ({ hub, token }) =>
        new Promise<StreamMeasurement | null>((resolve) => {
          let ws: WebSocketLike | undefined;
          let done = false,
            start: number | undefined;
          const samples: number[] = [];
          const finish = (result: StreamMeasurement | null = null) => {
            if (done) return;
            done = true;
            clearTimeout(timer);
            try {
              ws?.close(1000);
            } catch {
              /* already closed */
            }
            resolve(result);
          };
          const timer = setTimeout(finish, timeout);
          try {
            const url = buildLiveWebSocketUrl({
              url: options.url,
              project: options.project,
              hub,
            });
            ws = new Socket(url, [
              WS_SUBPROTOCOL_V1,
              WS_SUBPROTOCOL_PK_PREFIX + options.publishableKey,
              WS_SUBPROTOCOL_AUTH_PREFIX + token,
            ]);
            ws.addEventListener("error", () => finish());
            ws.addEventListener("close", () => finish());
            ws.addEventListener("message", ({ data }) => {
              if (done || typeof data !== "string") return;
              try {
                if (start === undefined) {
                  const hello = JSON.parse(data);
                  if (hello.type !== "hello" || hello.hub !== hub)
                    return finish();
                } else {
                  if (data !== "pong") return finish();
                  samples.push(performance.now() - start);
                  if (samples.length === 3)
                    return finish({
                      hub,
                      rttMs: samples.sort((a, b) => a - b)[1]!,
                    });
                }
                start = performance.now();
                ws!.send("ping");
              } catch {
                finish();
              }
            });
          } catch {
            finish();
          }
        }),
    ),
  );
  return results.filter((r): r is StreamMeasurement => r !== null);
}
