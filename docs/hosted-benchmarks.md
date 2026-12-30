# Hosted Compute and stream benchmarks

30 December 2026 · Andromedus 0.19.0 · Node 22.23.2

These tests used one disposable hosted preview and one client machine. They
measure a particular network path and a small number of calls. Use them to
choose a starting point, then repeat with your own workload and regions.

## Compute

For a lightweight calculation, keep a query. For a heavy one, give the
calculation a separate budget. Use a durable job if a player needs to close
the page and come back. Keep rendering and interactive physics local.

| Workload | Samples | Median round trip | p95 round trip |
| --- | ---: | ---: | ---: |
| 4,829-tick replay, query | 20 | 397 ms | 476 ms |
| Same replay, direct Compute | 20 | 406 ms | 553 ms |
| WebAssembly integer addition, server-only Compute | 20 | 402 ms | 557 ms |

After one warm-up per path, the client alternated the three calls sequentially.
The p95 is the 19th sorted observation. WebAssembly addition tests the cost
of calling a tiny module. It tells us little about arithmetic throughput.
Six queued replays took 40–44 ms from job creation to completion at the hub.
The client observed completion after a median of 882 ms, including submission,
a 125 ms wait before polling, and the status request.

### A calculation near one CPU second

Three direct calls and two durable jobs used the same 3-second allowance.
All five matched a local reference. Provider observations ranged from 938
to 976 ms of CPU. Direct calls returned in 1.30–1.41 seconds. Jobs finished
at the hub in 1.07–1.08 seconds. The client observed completion after 1.92
and 2.62 seconds. Both jobs exposed intermediate progress. This synthetic
loop measures integer work. A game's track builder may behave differently.

To repeat the test, copy the [lap example](../sdk/examples/lap-replay) to
a disposable project. Install SDK 0.19.0 and add this handler to
`andromedus/race.mjs`. Restrict the probe to a dedicated test account.

```js
export const spin = compute({
  cpu: "3s",
  args: {},
  handler: async ctx => {
    if (ctx.userId !== "driver0") throw new Error("Test account required");
    let x = 1;
    for (let part = 1; part <= 4; part++) {
      for (let i = 0; i < 175_000_000; i++) {
        x = (Math.imul(x, 1664525) + 1013904223) | 0;
      }
      await ctx.progress(25 * part);
    }
    return x;
  },
});
```

Deploy to the preview and use a session for the test account. Time
`client.compute(api.race.spin, {})` with `performance.now()`. For jobs,
time from `client.jobs.start` through the first completed `client.jobs.get`.
Check the result against the local value of `-1995768063`. Delete the preview after
testing. The five attempts reserve 15 seconds of daily Compute capacity.

### Reading CPU usage

The project counter tracks declared reservations. Setting the daily cap to
zero rejected a call without increasing that counter. In a separate stress
test, a billion iterations exceeded the 3-second limit. The call failed and
the provider reported 5,295 ms of CPU. Termination can lag behind the limit.
The live diagnostic stream captured 46 timing events for 60 attempts. Do
not derive charges or an aggregate cost estimate from this sample.

## Position streams

Eight authenticated clients on one machine sent staggered 16-byte absolute
positions into one restricted room for about 12 seconds per trial. A sample
could reach seven other clients. Delivery counts unique peer callbacks per
scheduled peer sample. Delay runs from the sender's API call to a receiver's
callback. Incoming bytes include application messages during the test and
drain period, excluding WebSocket and transport headers.

| SDK | Relay | Hz | Received / scheduled | Delivery | Median | p95 | kB per player |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.18 | old | 20 | 11,620 / 13,440 | 86.5% | 68.6 ms | 133.2 ms | 48.2 |
| 0.18 | old | 30 | 14,252 / 20,160 | 70.7% | 79.8 ms | 140.2 ms | 59.1 |
| 0.18 | new | 20 | 12,572 / 13,440 | 93.5% | 60.7 ms | 131.8 ms | 54.6 |
| 0.18 | new | 30 | 17,353 / 20,160 | 86.1% | 77.1 ms | 142.4 ms | 75.7 |
| 0.19 | new | 20 | 12,726 / 13,440 | 94.7% | 58.2 ms | 126.2 ms | 55.5 |
| 0.19 | new | 30 | 17,976 / 20,160 | 89.2% | 53.5 ms | 122 ms | 77.5 |
| 0.19 | new | 20 | 12,705 / 13,440 | 94.5% | 64.1 ms | 135.9 ms | 56.6 |
| 0.19 | new | 30 | 17,164 / 20,160 | 85.1% | 65.7 ms | 133 ms | 73.8 |

The old relay used a 33 ms timer. The new relay flushes complete batches
immediately and schedules partial batches in this room at 12 ms. All trials
delivered the final position to every peer. The new relay improved delivery
even with the old SDK. It also sent more bytes. These sequential trials
cannot isolate network variation, and one 30 Hz trial overlapped Compute
testing. The duplicate 0.19 rows are independent runs.

Start at 10 Hz and interpolate. Here, 20 Hz delivered a larger fraction of
the scheduled samples than 30 Hz. Use a durable write for outcomes that
must arrive. See [stream protocol and local tests](protocol.md#measure-stream-performance).
