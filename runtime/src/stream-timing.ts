// Operator-only diagnostic. Measure at the Worker event boundary, never log
// identities, topics, payloads or credentials. Worker clocks can be coarse.
import type { StreamOutcome, StreamProbe } from "./stream-relay";

export function streamTimer(
  every: string | undefined,
  clock = () => performance.now(),
  emit = (row: Record<string, number | string>) =>
    console.log(JSON.stringify(row)),
  random = Math.random,
) {
  const period = Number(every);
  if (!Number.isSafeInteger(period) || period < 16) return;
  // Follow every binary event only when diagnostics are enabled. Sampling
  // the gaps themselves would mistake skipped observations for stalls.
  const arrivals = new WeakMap<
    object,
    { at: number; run: number; lead?: number }
  >();
  return (socket: object): StreamProbe | undefined => {
    const ingress = clock();
    let state = arrivals.get(socket);
    const gap = state && ingress - state.at;
    if (!state) {
      state = { at: ingress, run: 1 };
      arrivals.set(socket, state);
    } else {
      if (ingress - state.at <= 5) state.run++;
      else {
        state.lead = gap;
        state.run = 1;
      }
      state.at = ingress;
    }
    if (random() >= 1 / period) return;
    // Snapshot before asynchronous context and account checks.
    const { run, lead } = state;
    let context: number | undefined,
      admitted: number | undefined,
      ready: number | undefined;
    let checkGapMs: number | undefined;
    let finished = false;
    return {
      context() {
        context = clock();
      },
      admitted() {
        admitted = clock();
      },
      checked(gapMs) {
        checkGapMs = gapMs;
      },
      queued() {
        ready = clock();
      },
      finish(outcome: StreamOutcome, drain?: number, fanout?: number) {
        if (finished) return;
        finished = true;
        const end = clock();
        try {
          emit({
            event: "stream_timing",
            outcome,
            totalMs: end - ingress,
            ingressRun: run,
            ...(checkGapMs === undefined ? {} : { checkGapMs }),
            ...(gap === undefined ? {} : { ingressGapMs: gap }),
            ...(lead === undefined ? {} : { precedingGapMs: lead }),
            ...(context === undefined ? {} : { contextMs: context - ingress }),
            ...(admitted === undefined || context === undefined
              ? {}
              : { admissionMs: admitted - context }),
            ...(admitted === undefined || ready === undefined
              ? {}
              : { relayMs: ready - admitted }),
            ...(drain === undefined ||
            fanout === undefined ||
            ready === undefined
              ? {}
              : {
                  batchMs: drain - ready,
                  encodeMs: fanout - drain,
                  fanoutMs: end - fanout,
                }),
          });
        } catch {
          /* Diagnostics cannot interrupt fanout. */
        }
      },
    };
  };
}

// Require an explicit project, hub and fixed UTC cutoff, even on cold start.
// A forgotten diagnostic setting must not collect traffic from other games.
export function scopedStreamTimer(
  env: Pick<
    import("./types").LiveEnv,
    | "LIVE_STREAM_SAMPLE_EVERY"
    | "LIVE_STREAM_SAMPLE_PROJECT_ID"
    | "LIVE_STREAM_SAMPLE_HUB"
    | "LIVE_STREAM_SAMPLE_UNTIL"
  >,
  now = Date.now,
  random = Math.random,
) {
  const project = env.LIVE_STREAM_SAMPLE_PROJECT_ID;
  const hub = env.LIVE_STREAM_SAMPLE_HUB;
  const until = Date.parse(env.LIVE_STREAM_SAMPLE_UNTIL ?? "");
  if (
    !project ||
    !hub ||
    !env.LIVE_STREAM_SAMPLE_UNTIL?.endsWith("Z") ||
    !(until > now())
  )
    return;
  const timer = streamTimer(
    env.LIVE_STREAM_SAMPLE_EVERY,
    undefined,
    undefined,
    random,
  );
  if (!timer) return;
  return (
    socket: object,
    attachment?: { projectId: string; hub: string } | null,
  ) =>
    attachment?.projectId === project && attachment.hub === hub && now() < until
      ? timer(socket)
      : undefined;
}
