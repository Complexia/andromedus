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

interface ProbeOptions {
  url: string;
  project: string;
  publishableKey: string;
  WebSocket?: WebSocketConstructor;
  /** Total budget per route, including recovery. Defaults to 10 seconds. */
  timeoutMs?: number;
  /** Retry a missing measurement once. Defaults to true. */
  retry?: boolean;
}

// Keep a separate clock per ping. WebSocket frames are ordered, so the
// three measurements can overlap even on a high-latency route.
function attempt(
  Socket: WebSocketConstructor,
  url: string,
  protocols: string[],
  hub: string,
  budget: number,
) {
  return new Promise<StreamMeasurement | null | "invalid">((resolve) => {
    let ws: WebSocketLike | undefined;
    let done = false,
      hello = false;
    let next: ReturnType<typeof setTimeout> | undefined;
    const sent: number[] = [],
      samples: number[] = [];
    const finish = (result: StreamMeasurement | null | "invalid" = null) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      clearTimeout(next);
      try {
        ws?.close(1000);
      } catch {
        /* already closed */
      }
      resolve(result);
    };
    const timer = setTimeout(finish, budget);
    const ping = () => {
      if (done) return;
      try {
        sent.push(performance.now());
        ws!.send("ping");
        if (!done && sent.length < 3) next = setTimeout(ping, 8);
      } catch {
        finish();
      }
    };
    try {
      ws = new Socket(url, protocols);
      ws.addEventListener("error", () => finish());
      ws.addEventListener("close", (e) =>
        finish(e.code === 1008 || e.code === 4001 ? "invalid" : null),
      );
      ws.addEventListener("message", ({ data }) => {
        if (done) return;
        if (typeof data !== "string") return finish("invalid");
        if (!hello) {
          try {
            const m = JSON.parse(data);
            if (m.type !== "hello" || m.hub !== hub) return finish("invalid");
          } catch {
            return finish("invalid");
          }
          hello = true;
          ping();
          return;
        }
        const start = sent[samples.length];
        if (data !== "pong" || start === undefined) return finish("invalid");
        samples.push(performance.now() - start);
        if (samples.length === 3)
          finish({ hub, rttMs: samples.sort((a, b) => a - b)[1]! });
        else if (sent.length === samples.length) {
          clearTimeout(next);
          ping();
        }
      });
    } catch {
      finish("invalid");
    }
  });
}

// Only share live measurements for the same endpoint, credentials, transport
// and budget. Never retain a ticket once its last attempt settles.
const pending = new WeakMap<WebSocketConstructor, Map<string, Promise<StreamMeasurement | null>>>();

async function probe(
  Socket: WebSocketConstructor,
  url: string,
  protocols: string[],
  hub: string,
  budget: number,
  retry: boolean,
  remaining: () => number,
) {
  const first = await attempt(
    Socket,
    url,
    protocols,
    hub,
    retry ? budget * 0.65 : budget,
  );
  if (first === "invalid") return null;
  if (first || !retry) return first;
  const pause = 50 + Math.random() * 100;
  if (remaining() <= pause) return null;
  await new Promise((resolve) => setTimeout(resolve, pause));
  const left = remaining();
  if (left <= 0) return null;
  const second = await attempt(Socket, url, protocols, hub, left);
  return second === "invalid" ? null : second;
}

/** Measure warm round trips on the gameplay transport, excluding setup.
 * Only missing routes retry. Keep the origin in trusted app config. */
export async function measureStreamRoutes(
  options: ProbeOptions,
  tickets: readonly StreamProbeTicket[],
): Promise<StreamMeasurement[]> {
  validateRoutes(tickets);
  const Socket = options.WebSocket ?? globalThis.WebSocket;
  const timeout = options.timeoutMs ?? 10_000;
  if (
    !Socket ||
    !Number.isFinite(timeout) ||
    timeout < 1 ||
    timeout > 30_000 ||
    tickets.some(
      (t) => t.probe !== true || !t.token || !Number.isFinite(t.expiresAt),
    )
  )
    throw new Error("Invalid stream probe configuration.");
  const deadline = performance.now() + timeout;
  const results = await Promise.all(
    tickets.map(async ({ hub, token, expiresAt }) => {
      const url = buildLiveWebSocketUrl({
        url: options.url,
        project: options.project,
        hub,
      });
      const protocols = [
        WS_SUBPROTOCOL_V1,
        WS_SUBPROTOCOL_PK_PREFIX + options.publishableKey,
        WS_SUBPROTOCOL_AUTH_PREFIX + token,
      ];
      const remaining = () =>
        Math.min(deadline - performance.now(), expiresAt - Date.now());
      const budget = remaining();
      if (budget <= 0) return null;
      // Leave time for a fresh handshake. Respect short caller deadlines.
      const retry = options.retry !== false && budget >= 500;
      let active = pending.get(Socket);
      if (!active) pending.set(Socket, active = new Map());
      const key = JSON.stringify([url, hub, protocols, expiresAt, timeout, retry]);
      let request = active.get(key);
      if (!request) {
        request = probe(Socket, url, protocols, hub, budget, retry, remaining)
          .finally(() => active.delete(key));
        active.set(key, request);
      }
      const result = await request;
      return result && { ...result };
    }),
  );
  return results.filter((r): r is StreamMeasurement => r !== null);
}
