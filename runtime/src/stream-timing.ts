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
  return (): StreamProbe | undefined => {
    if (random() >= 1 / period) return;
    const ingress = clock();
    let context = ingress,
      admitted = ingress,
      ready = ingress;
    let finished = false;
    return {
      context() {
        context = clock();
      },
      admitted() {
        admitted = clock();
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
            ...(drain === undefined || fanout === undefined
              ? {}
              : {
                  contextMs: context - ingress,
                  admissionMs: admitted - context,
                  relayMs: ready - admitted,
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
