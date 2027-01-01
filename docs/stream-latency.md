# Measuring stream latency

Use a disposable, authorized project. This test opens real sockets and
consumes messages. Keep the same shard, application version and client build
across trials. Run from the runtime directory with Node 22.13 or later after
building the [SDK](protocol.md#measure-stream-performance). Build it on both
machines before distributing credentials.

For location-sensitive matches, [choose a shared hub](stream-placement.md)
before the trial and keep mixed-region cohorts separate.

## Two runners

On a trusted controller, set `ANDROMEDUS_URL` to your HTTPS API origin and
set `ANDROMEDUS_PROJECT`, `ANDROMEDUS_PUBLISHABLE_KEY` and
`ANDROMEDUS_SECRET_KEY` for the test project. Set `ANDROMEDUS_HUB` when
targeting a particular shard. Use synchronized system clocks and choose a
UTC start a few minutes ahead. This example uses two minutes.

```sh
start=$(node -p 'new Date(Date.now()+120000).toISOString()')
node scripts/stream-profile.mjs prepare /tmp/private-pair pair "$start"
```

Use a new private directory for each preparation. The controller issues
30-minute client credentials for test identities with two locked stream
topics. The project must support client token issuance. Use a dedicated
fixture with no other data or users. Each runner file contains a publishable
key and bearer tokens for its own peers. Privately transfer only 0.json to
machine A and 1.json to B. Never transfer the server key, commit these files
or include them in results. Run the corresponding command on each host
before the shared start.

```sh
node scripts/stream-profile.mjs run 0.json > a.jsonl
node scripts/stream-profile.mjs run 1.json > b.jsonl
```

Bring the two results back together and compare them.

```sh
node scripts/stream-profile.mjs compare a.jsonl b.jsonl
```

Delete the temporary credentials and retire the test fixture when finished.
A join failure invalidates that pair. Keep failed attempts in the experiment
log and use a fresh start for retries.

Each runner starts setup 21 seconds early. It admits new peers while fewer
than six are waiting for a socket, server hello or subscription confirmation.
The SDK retries stalled handshakes after a five-second timeout with backoff.
The runner checks the full group again after calibration. Inspect `join` for
maximum time to open (including retry backoff), maximum time from open to
confirmation, close codes and timeout counts. `ackTimeouts` counts the subset
that timed out after opening. A missed join produces a `joinFailure` row with
queued, connecting and unconfirmed counts. Both timeout recovery and failed
joins leave a nonzero runner exit status. Transient join failures preserve
later scheduled trials. Credential, protocol or rate errors during setup
stop the runner.

- `pair` schedules 32 peers at 30 Hz for 45 seconds. `control` schedules
  the same workload on one runner. Each schedules 43,200 positions.
- `matrix` runs 18 eight-second cases at 2, 8 and 32 peers, 10, 20 and
  30 Hz, alternating steady traffic with a 400 ms upstream hold beginning
  one second in. The hold queues writes in order before sending a burst.
  It models one kind of stall, without simulating network packet loss.
  For a longer stall, pass `holdMs: 700` in the trial row on both runners.
  Use the same workload with no hold as a control. At 30 Hz the longer
  hold can flush more than 16 positions per socket and trigger rejections.
- Reuse the fixture, distinguish the first setup from warm joins and
  alternate release order. Record measured placement and network paths.
  Two clients in one city with a distant shard test relay distance. Testing
  geographically mixed players requires clients in separate regions.
- To use a browser, bundle `scripts/stream-trial.mjs` with the SDK and
  invoke `await trial(config, row)` once per plan entry in a dedicated
  worker. For a separate main-thread control, pass a third argument
  `(driver, position) => draw(driver, position)` in a visible page. Runner
  zero draws the latest position of each local peer on the next animation
  frame. Keep the tab visible. A frame callback precedes display scanout.

## Recovering browser runs

Bundle `scripts/stream-browser.mjs` with the built SDK and call
`await runBrowserPlan("control-1", input, row => postMessage(row))`
from a dedicated Chrome worker on a trusted secure origin. Pass the parsed
private runner file as `input`. Use a unique ID per runner and plan.
A Web Lock excludes another tab with that ID on the same origin.

If the tab disappears, supply the same ID and runner file on the same
origin and browser profile. The worker reports saved rows again, flags
the unfinished trial as `interrupted`, marks elapsed starts as `missed`
and runs the remaining schedule. Use the returned array as the complete
log. Never append it to a partial log. Terminal join failures stop the
plan. Repeat interrupted cases only in a separately scheduled plan with
valid credentials. A single-trial run cannot resume mid-match.

Chrome's origin-private file system stores plan identifiers, timing
settings and result rows. The worker does not save keys or tokens.
Clearing site data loses checkpoints. After exporting results, remove
the file with
`await (await navigator.storage.getDirectory()).removeEntry("stream-trial-control-1.json")`.
For long runs the trial uses fixed-size numeric buffers and in-place
sorting for peer delays and gaps.

## Reproducing a backlog

After building the SDK, run `node scripts/stream-workerd.mjs --recovery`
from the runtime directory. It holds an old socket open during a 32-player
reconnect, forces local Worker hibernation, then switches senders. It checks
the new epoch, sender identities, compact delivery to all 31 peers and
the absence of extra handshakes.

Run `node scripts/stream-workerd.mjs --backpressure` for four eight-player
30 Hz trials with a 700 ms hold. The first and last hide the delay from
the client. The middle two set `exposeHold: true`, simulating a transport
that reports a nonempty WebSocket buffer during the hold. Compare writes,
replacements, explicit limit replies and final positions. Fewer writes can
mean the client skipped obsolete positions. The simulated buffer is a
controlled signal. Real transports may transfer bytes to the operating
system before congestion becomes visible.

Run `node scripts/stream-workerd.mjs --hidden` after building the SDK
to compare 32 players with `streamPings` off, on, on and off. The
700 ms hold queues text and binary frames in order and releases them
even if the sender has stopped. Compare `sdkBursts` at SDK handoff
with `bursts` on release, then compare both with actual relay limits.
Pacing adds pings and can skip positions. Record both costs.

Run `bun scripts/stream-congestion.ts` for a deterministic 160-second
30 Hz replay of 32 independent socket budgets with 120 ms ping RTT.
Each simulated stall starts at 120 s and lasts 531 ms, spanning 16
scheduled writes. Each row checks the sender budget. The relay earns
credit from the time the server handler receives each frame.

- A transport stall delays handler entry and automatic pongs. Without
  pacing the relay rejects 32 writes. With pacing the sender coalesces
  256 positions and the relay rejects none.
- An admission stall delays dispatch while handler arrivals and pongs
  stay evenly spaced. Both pacing modes report zero `limits` and 153,600
  charged inputs. For comparison, `dispatchControlLimits` counts the
  32 rejections when an independent relay processes the same frames
  without the handler timestamps, using dispatch time for credit.

The script asserts these outcomes and exits nonzero on a mismatch.
It isolates rate accounting from fanout and cannot attribute a real
incident to either path.

Run `bun scripts/stream-budget.ts` for a separate offline experiment. It
checks the baseline against the relay and models a temporary 24-token
ceiling for 34 ms after 500 ms of silence at the same 30/s refill rate.
The higher ceiling absorbs the modeled 700 ms hold but also admits 24
instead of 16 writes per repeated 800 ms burst. The relay retains the
16-token ceiling.

## Reading the measurements

Time arrays are [minimum, median, p95, p99] in ms, or null when unavailable.
The runner uses a monotonic clock anchored at the performance time origin.

- `joinMs` ends when all local peers subscribe. Calibration requests and
  responses use reserved tick values before play. `rtt` includes the return
  peer, SDK and both trips through the relay. With at most three probes per
  trial, use the raw distribution as a diagnostic only.
- `pingRtt` measures keepalive round trips. One socket per runner also
  pings once a second during play. The hosted hub auto-responds without
  dispatching the message to application code. This includes client and
  socket buffering and scheduling. It is a reference for connection delay,
  not an estimate of one-way propagation. `pingReplies` counts all replies
  timed during play, including regular SDK keepalives and optional stream probes.
- `schedule` measures SDK enqueue against the intended tick. `queue`
  measures enqueue to socket write, including any injected hold. A true
  send result counts toward `accepted`. Compare it with `scheduled`,
  `sdkWrites` and `writes` to locate client rejection, coalescing or
  cancellation and traffic still held by the transport wrapper.
- `bursts.writes` and `bursts.limitReplies` count position writes and
  stream limit replies by Unix second. Missing seconds have zero events.
  Align them with the hub's event counts on an isolated shard. Replies
  include return travel time. Hub counts may include other socket events.
  `maxGapMs` is the longest gap between writes on one socket and
  `maxBufferedBytes` samples WebSocket bufferedAmount before each write.
- `bursts.overBudget` replays the relay budget at the sender. Each socket
  starts with eight tokens and earns 30 per second up to 16. Calibration
  uses tokens but only gameplay writes count toward the reported excess.
  Compare with `relayLimits` for actual replies. A steady sender can still
  hit the limit after transport or dispatch stalls. These counters alone
  cannot identify the slow hop or distinguish a full room.
- `interruptions` records the first 64 gameplay drops of ready sockets.
  Both `atMs` and `readyMs` are offsets from the shared start. A missing
  `readyMs` means the runner saw no new subscription acknowledgement
  before measurement ended. Compare these offsets with limit replies
  independently of setup failures and teardown.
- `close` covers every socket attempt, including retries. After measurement
  the runner disposes all clients and waits up to two seconds total for
  close events. Keep browser workers alive until the trial settles. Check
  `codes`, `unclean`, `timedOut` and `waitMs` separately from play latency.
  Unclean or missing closes cause a nonzero runner exit status.
- `local` and `remote` measure enqueue to peer callback on the same and
  opposite runner. `transit` and `crossTransit` start at the socket write.
  They include both network legs, server handling, browser buffering and
  receive scheduling. They cannot identify a particular network hop.
- Across machines the raw times include clock offset. The minimum observed
  wire delay in each direction bounds the offset if delays are nonnegative
  and clock offset is stable. The midpoint assumes symmetric minimum paths.
  Report its half-width alongside each estimate. The mean of directional
  p95s cancels a constant offset. It is distinct from a pooled percentile.
- `gaps` and `crossGaps` measure per-sender intervals on one receiver clock.
  `lateLocal` counts same-runner samples over 100 ms. `age` measures age at
  a sampled draw and `render` measures callback to that frame. `freshness`
  samples age on every frame during play, even when a position stays on
  screen through a gap. `correction`
  is absolute prediction error in synthetic world units for a sinusoidal
  trajectory extrapolated from the last sample. It is not a physics score.
- Delivery excludes self echoes, invalid records, duplicates and stale
  ticks. The denominator is all scheduled peer deliveries. The difference
  after socket writes may include relay replacement, rejection, transport
  delay or missing callbacks. The observation window ends 850 ms after play.
  Check errors and final positions before interpreting the numbers.

## Replay jitter locally

From the runtime directory run `bun scripts/stream-jitter.ts` with and
without `--legacy`. The flag disables paired frames on the current relay.
For a release comparison, run the same script against both revisions.
Each 45-second simulation replays ordered arrivals for one room with a
fixed seed, staggered producers, jitter and delayed timer callbacks.
It measures one receiver and excludes its own samples.

`p95` and `p99` include recovered older samples. `latest99` measures only
the last sample per sender per frame. `queue99` measures arrival-to-flush
time and `age99` measures the age of the previous position on replacement.
All timings are in milliseconds. Compare delivery, bytes and frames per
second alongside latency. Dropping older samples can improve latency
percentiles while leaving gaps. This replay excludes the downstream network.

## Operator sampling

Run `node scripts/stream-workerd.mjs` for an offline Worker comparison with
sampling off, on, on and off. It uses generated keys and an unmetered
project. It does not measure paid account admission. For an isolated
instrumented Worker, operators can set `LIVE_STREAM_SAMPLE_EVERY` to a
positive integer of at least 16. For example, 64 randomly samples about one
binary message in 64. Also set `LIVE_STREAM_SAMPLE_PROJECT_ID` to the test
project ID, `LIVE_STREAM_SAMPLE_HUB` to its exact hub and
`LIVE_STREAM_SAMPLE_UNTIL` to a future ISO UTC timestamp ending in Z.
All four bindings are required. Use a dedicated test hub because every
room there is eligible during the window. Sampling stops at the cutoff.
Remove the bindings after the experiment. Logging has a cost.

The sampler keeps transient per-socket timing for all binary events when
enabled. Sampled `stream_timing` records omit identifiers and payloads.
`ingressGapMs` measures the interval from the previous binary event on
that socket, including unsampled events. `ingressRun` counts successive
arrivals no more than 5 ms apart, starting at one. `precedingGapMs` gives
the gap before that run when known. `checkGapMs` measures spacing between
stream rate checks on the socket after admission. First events lack a
previous gap. A short ingress gap after a long pause points to a burst
already present at handler entry. Regular ingress with closely spaced
checks suggests work queued during context refresh or admission. Checks
can finish out of order. Handler entry cannot separate upstream transport
from platform scheduling. The `rate_limited` outcome distinguishes an
empty bucket from other rejections. Completed timing stages remain visible
on rejected and replaced samples.

A fanout record breaks down event ingress through context refresh, admission,
relay checks, batch wait, batch encoding and synchronous socket dispatch.
Fanout means a dispatch attempt. It cannot confirm receipt. Other outcomes
record replacement, staleness, rejection or discard. Sampling does not
change authorization, pacing or billing. Worker clocks can remain fixed
within an event, so a zero duration can mean below clock resolution.
Compare distributions independently. Subtracting percentiles across
different trials cannot recover network latency.

For cost comparisons, separate setup and warm windows, confirm the shard
and reconcile socket upgrades with observed connections. Wait for delayed
provider counters and report measurement scope before applying rates.

## Disabled instrumentation overhead

From the runtime directory, pass a trusted copy of the baseline
`stream-relay.ts` to `node scripts/stream-overhead.mjs /path/to/stream-relay.ts`.
Both versions use the same codec and compiler. The script replays 43,200
deterministically jittered updates against each version, alternating order.
It discards ten warm-up rounds and reports 42 sorted process CPU measurements
each for baseline, legacy and compact. Compare medians and repeat to check
noise. The run checks charges, frames and timer counts across all three
and tracks compact bytes separately. This isolates relay
code and excludes sockets, account checks and Worker dispatch.

## Example interpretation

In two 45-second runs with 32 peers at 30 Hz on version 0.21.7, two
machines in Melbourne using a Melbourne relay delivered 95.73% and 95.81%
of scheduled positions. The mean of the two directional p95s was 115.7 ms
and 106.6 ms. From socket write onward the same measure was 110.8 ms and
100.9 ms. The runs used Chrome in a dedicated worker and Node on Linux.

Changing the relay to Los Angeles with the clients in the same city raised
the mean directional p95 to 299.9 ms and 290.1 ms. All final positions
arrived, but both distant runs reported rate-limit errors. Include failures
and gaps when comparing placements. The runs did not measure a distributed
player population or low-end phones. Server sampling was off, so the
post-write interval cannot be attributed to the relay alone.

## Measuring compact slots

From the runtime directory run `bun scripts/stream-slots.ts` for deterministic
jitter, mixed readers, eight simulated replacements and 64-byte IDs.
Run `node scripts/stream-workerd.mjs --slots` for a local Worker comparison
with negotiation off/on/on/off. The startup binding is included in byte
counts. `bindingFrames` and `compactFrames` count the two new frame types.
`relayLimits` counts explicit stream rejections separately from other SDK
errors. A rate of 29 Hz is also accepted for diagnostic trials.

In a 45-second synthetic replay of 32 senders at 30 Hz with 16-byte
positions, compact batches reduced downstream bytes from 38,695,264 to
28,639,424 (26%). A half-upgraded room used 33,667,344 bytes. Delivery
remained 98.60%, with identical timer and frame counts. With eight sender
replacements and 64-byte IDs, savings reached 74%. Simulated p95 age
through relay dispatch was unchanged at 53.1 ms. This excludes downstream
transport and rendering. It does not establish a hosted latency improvement.

An experimental shorter deadline for carried samples raised delivery to
99.27% but increased frames by 28% and widened p95 update gaps from 60.8
to 65.1 ms. It remains a benchmark-only variant. On the synthetic sine
trajectory, capped prediction reduced p95 absolute error at the next sample
from 0.665 to 0.044 units. Measure with your own motion and corrections.
