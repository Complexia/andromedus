# Check a lap with shared code

Run `node verify.mjs` in this folder. The fixture covers a simplified straight
course split into ten sectors. The driver coasts, accelerates or brakes every
1/120 second. The test checks the first finish at tick 4,829 (40,242 ms)
and rejects truncated, trailing, oversized and malformed inputs. The printed
mean measures local CPU for the replay loop alone.

Copy this folder to a scratch project with the SDK installed and run
`bunx andromedus dev` there. Use a CLI that includes this example. The
function in `andromedus/race.mjs` and the browser import the same
`physics.mjs`. For a browser check, serve the project root locally and
run this in a module on that page in each engine.

```js
import { replay } from "./physics.mjs";

const inputs = "110002110010".repeat(403).slice(0, 4829);
const local = replay(inputs);
console.assert(local.ticks === 4829 && local.elapsedMs === 40242);
```

Use a client connected to the local backend, then a disposable hosted preview.
Import `api` from `./andromedus/_generated/api` in your app and pass the same
inputs to `client.query(api.race.check, { inputs })`. Compare the
course, ticks and elapsed time. Repeat with the longest allowed input. Each
standard hosted query attempt gets 50 ms of CPU and a 5 second response deadline. Time the
first and subsequent calls separately. A round trip includes network delay.

For SDK 0.19.0 and later, compare the same replay on Compute. A hosted
client needs a session. Use a different key for each distinct run.

```js
const direct = await client.compute(api.race.simulate, { inputs });
const job = await client.jobs.start(api.race.simulate, { inputs }, {
  idempotencyKey: "test-lap-1",
});
const stop = client.jobs.watch(job.id, j => console.log(j.status, j.result));
```

Both paths should return the same value as the query. Each attempt reserves
100 ms of the daily Compute budget. Use a query for this small fixture in
practice. Choose Compute when the worst case needs more than 50 ms.

The public query is a timing probe. It accepts synthetic inputs and never
writes scores. For ranked play, authenticate the player and repeat the check
on the server before recording a finish. Bind the run to a server-selected
course version and prevent duplicate submissions. Replays alone cannot
prove that a human supplied the inputs.

## Save a verified personal best from an action

Use a build of the CLI and SDK with `ActionCtx.runCompute` and deploy to a
matching runtime. Versions through 0.19.1 require a separate trusted caller.
Rebuild the functions after upgrading. The example uses the global hub.

With a signed-in client, try the following after importing the generated API.

```js
const inputs = "110002110010".repeat(403).slice(0, 4829);
const { run } = await client.mutation(api.ranked.begin, {});
const accepted = await client.action(api.ranked.submit, { run, inputs });
const ticks = await client.query(api.ranked.best, {});
console.log({ accepted, ticks }); // First accepted finish gives 4829 ticks.
```

[The ranked handlers](andromedus/ranked.mjs) keep one active run per player
and course. Starting a run replaces the previous one. The browser sends only
the run number and one command per tick. The action rejects malformed logs,
old runs and lengths that cannot improve the player's best. It awaits
`ctx.runCompute(internal.ranked.verify, { inputs })`. The internal mutation
rechecks the authenticated player, run and course against the replay and
stores the tick count only if it still wins. A failed check never records a
score. A completed run cannot overwrite a later one.

The fixture uses a 500 ms reservation to illustrate a heavier simulation.
That allows at most 600 attempts on Free or 120 on an anonymous preview
per UTC day if no other Compute runs. A failed replay consumes a reservation
once dispatched. Simultaneous submissions can both consume CPU. Add
per-player admission limits and restrict who can start a ranked run before
opening a real competition. Remove the public timing probes in `race.mjs`
when you no longer need them. Anyone with a session could otherwise use
the public simulation to spend the same budget.
