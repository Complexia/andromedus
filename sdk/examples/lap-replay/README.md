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
hosted attempt gets 50 ms of CPU and a 5 second response deadline. Time the
first and subsequent calls separately. A round trip includes network delay.

The public query is a timing probe. It accepts synthetic inputs and never
writes scores. For ranked play, authenticate the player and repeat the check
on the server before recording a finish. Bind the run to a server-selected
course version and prevent duplicate submissions. Replays alone cannot
prove that a human supplied the inputs.
