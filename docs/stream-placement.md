# Choosing a stream hub for a match

A lobby in Melbourne and a lobby in Denver can use different shards of one
project. Everyone in one race needs the **same hub and room**. Run placement
once at matchmaking and reuse the stored decision through reconnects.

This opt-in flow needs an SDK and Worker with `/stream-sessions`, a claimed
project with manual sharding, server-issued identities and at least two
configured shards for a comparison. For one known region, an existing match,
managed-only sign-in or a project using tenant revocation grants, keep your
existing routing and authorization path. No placement database is created.

## Measure once per player

Your trusted matchmaker owns the candidate list. Start with two candidates
and use at most four. Each player briefly opens one socket per candidate.
Allow for this in the connection budget, stagger large parties and reuse
fresh reports within a lobby. Run probes before filling the room.

```ts
// Server, after checking lobby access. Keep the server key here.
import { createAndromedusServer, type StreamRoute } from "andromedus/server";

const server = createAndromedusServer({ url, project, secretKey });
const pool: StreamRoute[] = [
  { hub: "shard-0", locationHint: "oc" },
  { hub: "shard-1", locationHint: "wnam" },
];
const probes = await Promise.all(pool.map(route => server.streamProbe(route)));
```

Return only the probe tickets to the authorized player. Each expires in 60
seconds and permits ping only. Use a trusted origin from the game config.

```ts
// Client
import { measureStreamRoutes } from "andromedus";

const report = await measureStreamRoutes({ url, project, publishableKey }, probes);
```

Each report gives the median of three round trips after the WebSocket hello,
excluding setup. Pings can overlap, starting the next ping on reply or
after 8 ms, whichever comes first. On a timeout or transport failure the
SDK retries just the missing route once, with a randomized 50–150 ms pause.
Successful measurements stay in the report. A malformed hello, an explicit
policy refusal or an expired ticket stops that probe. Failed routes are
omitted. The default total budget is 10 seconds, including retries.
Set `timeoutMs` up to 30 seconds. The first attempt gets 65% of the budget
when retrying. Set `retry: false` for one attempt. Budgets below 500 ms
also use one attempt. Each retry opens a new socket and uses normal quota.

Concurrent calls in one SDK instance share an in-flight measurement for the
same route, credentials, expiry, WebSocket constructor, timeout and retry
policy. Each caller receives an independent result. No completed result is
cached. Issue separate tickets to each player and use separate tickets when
simulating independent players in a load test.

RTT approximates network cost.
It excludes gameplay batching and rendering. Budget normal message, socket
and project usage. Stop probing when the match starts.

## Choose and pin one hub

Collect one fresh report per authenticated roster member in join order.
Treat measurements as untrusted performance suggestions. Authenticate the
player, check membership and choose the room ID independently of the report.
The selector discards routes missing any player, then minimizes median RTT
plus worst RTT. Ties favor a lower worst RTT, then hub name. For example,
10/20/240 ms loses to 88/84/70 ms because the third player saves 170 ms.
Compare `firstPlayer` on the same reachable set. If nothing is reachable
by all players, retry matchmaking or use a known shared fallback.

```ts
// Server. These two database operations belong to your matchmaker.
import { selectStreamRoute } from "andromedus/server";

const { selected, firstPlayer } = selectStreamRoute(pool, reports);
const match = await matches.insertOrRead(matchId, {
  hub: selected.hub, locationHint: selected.locationHint, room: matchId,
});
await matches.requireMember(matchId, playerId);
const session = await server.streamSession({
  hub: match.hub, locationHint: match.locationHint, room: match.room,
  userId: playerId, expiresInSeconds: 300,
});
```

Use an atomic insert keyed by match ID. Return the winning row even when
another request wins the race. Use a unique room of 1–64 ASCII letters,
digits, dashes or underscores. Return each player only their own session.
The server endpoint accepts a server or admin key. Session tokens are bound
to this project, player, hub and restricted room. They cannot call functions,
read documents, change identity or join other topics. Ordinary project access
checks, connection quotas, stream rate limits and the 32-socket cap apply.
A ticket does not reserve a seat.

```ts
// Client. Use a separate connection for general application data.
import { AndromedusClient } from "andromedus";

const client = new AndromedusClient({
  url, project, publishableKey, hub: session.hub, token: session.token,
});
const race = client.stream(session.room, { restricted: true, hz: 20, onBatch });
```

Sessions last five minutes by default and at most 15 minutes. Recheck
membership before renewal, close the old stream and client and connect with
a fresh session on the stored route. Denying renewal leaves the previous
ticket usable until expiry. Choose a shorter TTL if needed. This flow does
not replace immediately revocable scoped grants. To roll back, stop issuing
tickets for new matches and drain existing matches on their original hubs.

## Verify actual placement

[Cloudflare location hints](https://developers.cloudflare.com/durable-objects/reference/data-location/)
apply on first use and are best effort. Use fresh shards for placement tests.
An earlier deployment or request can have created the object already. Check
the object's actual colo in provider analytics. Record the requested hint,
observed colo, first-player route, selected route and measured gameplay
separately. A hint cannot relocate a live room. Keep durable game data on
its existing hub.

After building the SDK, run `node scripts/stream-placement.mjs` from the
runtime directory for a local two-shard test with generated credentials.
See [stream latency measurements](stream-latency.md) for hosted trials.
