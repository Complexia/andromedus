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
