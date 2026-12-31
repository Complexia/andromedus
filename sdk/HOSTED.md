# Hosted applications and recovery

Use a compatible Worker when self-hosting.
Rebuild and redeploy existing workflow bundles with the updated SDK to use
checkpointed failure handling. The local trials below run from the source repository.

## From a blank folder to a claimed application

With a matching CLI on PATH, use a fresh branch and synthetic data.

```sh
andromedus create mossbell --auth guest --json
cd mossbell
npm install
npx andromedus preview --branch trial --json
npx andromedus doctor --preview trial --json
npx andromedus trace "$TRACE_ID" --linked --preview trial --json
npx andromedus claim --preview trial
```

Share only the preview URL. Keep claim output private. The owner follows the link
and signs in. Check claim status again before supplying a new owner Server key through
`ANDROMEDUS_CLAIMED_KEY`. Claim rotates server and signing credentials. Redeploy
trusted source after claim. Review all preview data, variables and pending work first.

```sh
npx andromedus deploy --claimed trial --json
npx andromedus doctor --claimed trial --json
npx andromedus release inspect --app --claimed trial --json
```

Check the command exit status and JSON `ok` field. Doctor reports `healthy`, findings,
suggested next actions and up to ten failing trace IDs from the latest 100 function logs.
Use `--linked` to correlate parent trace IDs and enqueued work IDs in the latest
500 hub calls. Reused application IDs can join unrelated calls. The read-only MCP tool `diagnose_preview` reports preview health without credentials.
Missing traces can reflect retention. Use the same project for subsequent trace lookups.

New starters set `deployApp: true` in `andromedus.json`. Use `deploy --backend` for
functions alone, `deploy --app` for a combined release on older projects, and
`deploy --dry-run` for a backend preview. Set `auth` to `guest`, `managed` or `none`.
Guest and managed starters require managed guest sessions. Managed apps also require
email after claim. Anonymous previews provision only guest access for these modes.
Choosing none skips the auth requirement. It does not change project permissions.
Storage uses available project storage by default. Declare `"storage": "r2"` to
refuse activation without an R2 bucket. Existing project settings and provider
credentials remain under operator control.

Use distinct projects and credentials for development and production.
For example, set `ANDROMEDUS_DEV_PROJECT`, `ANDROMEDUS_DEV_SECRET_KEY` and
`ANDROMEDUS_DEV_PUBLISHABLE_KEY` in the shell. Set `ANDROMEDUS_DEV_URL` for a
self-hosted edge. Replace DEV with PROD for production. Ensure these resolve to
different projects. The CLI does not create them or enforce distinct slugs.
Before staging frontend files, including prebuilt exports, the CLI checks for
foreign publishable keys and known server secrets. The scan includes literal
values of at least eight characters from the local default, dev, prod and preview
function stores. Only the selected store supplies backend deployment values.
Short, encoded or dynamically assembled values can evade this check. Build
separately for each project.

```sh
npx andromedus env set WEBHOOK_SECRET --from-env TEST_SIGNING_SECRET --environment dev
npx andromedus deploy --environment dev --json
npx andromedus doctor --environment dev --json
npx andromedus trace "$TRACE_ID" --linked --environment dev --json
```

The CLI writes variable files with mode 0600. Keep the entire `.andromedus/`
directory private. These are local plaintext files. The dev and prod stores use
`env.dev.json` and `env.prod.json`. Each preview has a separate file and a claimed
deploy uses its branch file. Deployment replaces hosted values if a file exists,
including an empty object. Otherwise hosted values persist. Hosted variables live
in private project SQLite and are visible to all deployed application code.
Asset scanning is best effort. Build only trusted code and never expose secrets
through frontend variables.

## Diagnose preview latency

On eligible unclaimed public previews, a single hub stores the database and a
verified copy of the project's access policy. The router checks credentials
on every request. After setup the hub can check that policy locally for
queries, mutations, actions, Compute runs and ordinary WebSocket connections,
even after hibernation. No SDK option or keepalive is needed. Your handlers
still need to check whether the caller may read or change each record.

1. Choose a read-only query in your preview. Send the same authenticated
   `POST /v1/projects/<slug>/fn/query?timing=1` twice, then repeat after a
   pause. Use your usual request body and credentials in headers. A
   publishable key alone does not enable timing.
2. Inspect the `Server-Timing` response header on each successful call.
   Compare `config` (finding the project) with `auth` (checking credentials
   and request limits). A router may need to look up the project even when
   the hub already has its policy.
3. Inside `rpc`, look for `access` with `desc="local"` when the hub used its
   saved policy. A description of `lookup` indicates a fresh policy check.
   The `exec` metric includes admission and execution. Both are already
   included in `rpc`. All durations are elapsed milliseconds.

If the route or policy is missing, the control service may still be needed.
Claiming, suspending or deleting a preview requires the hub to retire the
policy first. If that acknowledgement fails, check the preview status before
retrying the operation. A retired policy requires fresh checks even if the
operation rolled back. See the
[runtime reference](https://github.com/Complexia/andromedus/blob/main/runtime/README.md#local-authorization-for-anonymous-previews)
for scope and deployment requirements.

## How long can a hosted function run?

Each standard function attempt gets **50 ms of isolate CPU time** and a **5 second response
deadline**. A one-second computation exceeds the CPU budget. Waiting for I/O
uses part of the response deadline. The backend bundle is limited to 768 KiB.
Local development does not enforce the hosted timing limits. Run
`andromedus production-check --json` to see `hostedFunctionLimits` and the
compiled size in a full app. Measure the first request after deploying a
preview and repeat with the largest supported input. Network latency and
queueing contribute to elapsed time.

### Share physics with a game

Use a relative import such as `import { replay } from "../src/physics.js"`
in `andromedus/race.ts`. Local dev follows literal relative imports of
`.js`, `.mjs`, `.ts` and `.tsx` modules within the project. Keep them in
ordinary source directories outside hidden folders and avoid symlinks.
Edits to imported files reload the backend. Only exports in the functions
tree are discovered as endpoints. Keep the shared code portable and free
of secrets, DOM access and Node APIs.

See the [lap replay example](examples/lap-replay/README.md) for a fixed-step
check with a precomputed course. If the worst case still exceeds the budget,
store the input privately and use a trusted worker to verify it asynchronously.
Check the player, run ID and course version before accepting the result in an
idempotent internal mutation. Show a pending score until it finishes.

## Compute

Use SDK and CLI 0.19.0 or later. Self-hosters should upgrade the runtime first.
Start locally without an account. To try the [replay fixture](examples/lap-replay/README.md),
copy its folder and add this export in `andromedus/race.mjs`, reusing the
existing `v` and `replay` imports.

```ts
import { compute } from "./_generated/server";

export const simulate = compute({
  cpu: "2s",
  args: { inputs: v.string() },
  handler: async (ctx, { inputs }) => {
    await ctx.progress(10);
    return replay(inputs);
  },
});
```

Choose a direct or durable invocation. A hosted client needs a verified
session, including a guest token where allowed. In open local dev, callers
without a session share a single local identity. Run only trusted code locally.

```ts
const result = await client.compute(api.race.simulate, { inputs });

// Alternatively persist the job ID and resume with client.jobs.get(id).
const job = await client.jobs.start(api.race.simulate, { inputs }, {
  idempotencyKey: runId,
});
const stop = client.jobs.watch(job.id, current => {
  console.log(current.status, current.progress, current.result);
});
// stop() ends observation. await client.jobs.cancel(job.id) cancels the job.
```

In React, import `useJob` from `andromedus/react` under the provider.
`const { job, isLoading, error } = useJob(id)` observes the job until it
finishes. Pass null to pause. Status reads poll with backoff, count as
requests and can skip progress updates. Job states are queued, running,
completed, failed and canceled. Only the submitting identity can read or
cancel a job. Cancellation discards a late result. An executing isolate can
continue until it stops or reaches its limit. Keep durable results elsewhere.
The hub retains up to 128 finished jobs for up to 24 hours. Idempotency keys
are scoped to the submitter for that retention period. Use a string of 1–128
characters and retry with identical JSON, including key order.

### Verify a replay from a backend action

With CLI and SDK 0.20.0 or later and a matching runtime, an authenticated
action can call a private calculation and then record the verified result.
Rebuild and deploy the functions after upgrading. For SDKs through 0.19.1,
keep using a trusted server with `server.fn.compute` and a server key.

```ts
// Inside an authenticated action, after checking the run and input bounds:
const { player, finish } = await ctx.runCompute(internal.ranked.verify, { inputs });
if (!finish) return false;
return ctx.runMutation(internal.ranked.record, {
  run, player, version: finish.course, ticks: finish.ticks,
});
```

The [ranked example](examples/lap-replay/andromedus/ranked.mjs) checks
the player, run and course version before saving a personal best. Keep
the verifier private with `internalCompute`. Choose its reference in the
action. Never take a handler path or a verified time from the browser.

- A top-level action on the global hub needs a session or server key.
  The calculation receives the caller's `ctx.userId` or null for a server
  key. Await the result inside the action. This operation starts a direct
  calculation. Use the jobs API for durable work.
- The entire hosted action still has a five-second response deadline.
  Leave time for other work and the return trip. Requests and results
  must fit both the project payload limit and the action's 384 KiB
  capability envelope with metadata. Calls share the usual direct slots
  and CPU budget.
- With a 500 ms limit, 300 seconds on Free can cover 600 attempts in a
  UTC day if nothing else uses Compute. Reject input logs that cannot
  beat an existing time before dispatch. Check again before committing.
  Concurrent submissions may each spend a reservation.

### Limits and admission

- The handler receives `ctx.userId` (null for a server call) and
  `await ctx.progress(percent)`. Report at most 100 whole percentages from
  0 to 100. Completion sets 100. Hosted execution has no database, storage,
  secrets or outbound access. Avoid mutable globals in shared isolates.
- Set a whole number of milliseconds or seconds, from `"1ms"` to `"30s"`.
  The response deadline adds five seconds. Local workers enforce the wall
  deadline and check CPU after execution when the runtime exposes thread CPU.
- JSON inputs and results each fit the project's payload limit up to 512 KiB.
  Import a local binary with `import mod from "../math.wasm"` and call
  `new WebAssembly.Instance(mod)`. For TypeScript add
  `declare module "*.wasm" { const mod: WebAssembly.Module; export default mod; }`
  in a declaration file. Up to 16 static binaries count toward the 768 KiB
  bundle limit after base64 encoding. Hosted isolates have 128 MB of memory.
- Hosted admission is global per project, with two direct and two background
  slots and 64 pending jobs. Work runs outside database transactions. A
  background interruption or timeout gets one retry. A replaced release
  cannot resume an old job. Local dev shares two slots.
- When both direct slots are occupied, direct calls (including
  `ctx.runCompute`) wait in arrival order for up to two seconds. Up to eight
  calls can wait in memory with 2 MiB of combined JSON arguments. Waiting
  counts toward the action's five-second deadline. A full queue or expired
  wait returns `limit_exceeded` without reserving Compute CPU. Use
  `jobs.start` for work that needs to survive a restart or a longer backlog.
- Each attempt reserves its full CPU limit against the UTC day, including
  retries, failures and canceled work already dispatched. The default daily
  ceilings are 60 seconds for anonymous previews, 300 for Free, 3,600 for
  pay as you go, 7,200 for Pro and 36,000 for Scale. Local dev starts at 300.
  Use a server key with `await server.fn.computeUsage()` to inspect reservations
  and `await server.fn.setComputeBudget(60000)` to set a persistent 60-second
  cap. Pass zero to pause new attempts. Reservations guard capacity. There
  is no additional CPU charge during this preview. Normal call, storage and
  request accounting still applies.

## Hosted handlers

See [the runnable SaaS example](../runtime/scripts/smoke-functions.mjs) for a
complete bundle. Export a default `httpRouter()` from `http.ts` and a default
`cronJobs()` from `crons.ts`. Use named queue and workflow exports.

```ts
export const documents = defineQueue({
  name: "documents",
  handler: async (ctx, message) => {
    await ctx.workflows.create("process", { params: message.body })
  }
})
export const process = defineWorkflow({
  name: "process",
  handler: async (ctx, { id }) => {
    const summary = await ctx.step.do("summarize", async () => {
      const file = await ctx.storage.get(id)
      if (!file) throw new Error("Missing document")
      return ctx.ai.generate({
        model: "approved-model", prompt: new TextDecoder().decode(file.bytes),
        idempotencyKey: id
      })
    })
    await ctx.step.sleep("pause", 1000)
    return ctx.step.do("notify", () => ctx.email.send({
      to: "trial@example.invalid", subject: "Ready", text: summary, idempotencyKey: id
    }))
  }
})
```

- Public routes use `/v1/projects/<slug>/http/<route>` and GET, POST, PUT, PATCH
  or DELETE. Verify the raw UTF-8 text, timestamp and replay ID before accepting a
  webhook. The example uses a test HMAC and a Stripe-style header. Real providers
  have their own signature formats. Only content-type, stripe-signature, webhook-id,
  webhook-timestamp, webhook-signature and x-hub-signature-256 pass through.
  No session is inferred. Responses are text or JSON with platform-controlled headers.
- Cron targets must be deployed mutations or actions. Recurring schedules require
  an owner project. Use `crons.daily("cleanup", {hourUTC: 3, minuteUTC: 0}, "workers:cleanup")`.
  The runtime replaces up to 32 schedules on deployment. Use
  `ctx.scheduler.runAfter(1000, internal.workers.cleanup, {})` for a one-shot job.
- Await every intent. Use `ctx.queues.send("documents", {id})` and
  `ctx.workflows.create("process", {params: {id}})`. Hosted consumers receive one
  message at a time. Set maxBatchSize to 1 or omit it. The stored policy includes
  maxRetries (1–50 total attempts), backoff (constant, linear or exponential)
  and an optional deadLetterQueue. Replay returns to the original consumer.
  Look for `fn.documents` and `fn.process` on the global hub. Pre-claim work uses
  `preview-fn.` and cannot run as owner work. Pending work resolves current handlers.
  Keep handler names, argument formats and recorded step meanings compatible.
- Use unique deterministic step names, sequential awaits and JSON results. Each
  step checkpoints before replay from the beginning. Suspension leaves application
  catch and finally blocks untouched. Keep side effects inside steps. Up to 64
  steps support do, sleep, sleepUntil, waitForEvent and shard handoff.
  For example, use `await ctx.step.do("index", index, {retries:{limit:2,delayMs:500,backoff:"linear"}})`.
  Retry limits range from 0 to 20 additional attempts and default to zero. Every
  failed attempt discards its local writes and pending intents. After exhaustion
  the host records failure and replays the workflow. The catch block receives
  `Workflow step failed.` and may await a separate compensating step. Keep
  compensation idempotent because external effects can survive local failure.
  Uncaught failures can end the workflow. Rebuild existing bundles for this behavior.
  The runtime rejects a fallback result that leaves an open step unfinished.
- Use `await ctx.step.waitForEvent("review", {type:"approval",timeoutMs:60000})`
  to consume one matching payload. Timeout throws on replay. From the server call
  `server.workflows.sendEvent(id, {type:"approval",payload:true}, {hub:"global"})`.
  Pass the same hub to get, pause, resume and terminate. Without an explicit hub
  or shard key, server workflow calls use ID-based routing on sharded projects.
  The separate server API also accepts routing on external dispatch, for example
  `server.workflows.dispatchExternal(id, "render", {url}, {hub:"global"})`.
  The signed callback token carries the dispatching hub. For callbacks using
  only a server key, pass the same routing options as the original dispatch.
- Custom execution timeouts, dispatchExternal, arbitrary fetch, queue batching,
  hot state and multipart operations are outside this hosted subset. Use storage IDs
  for background work. Rebuild and redeploy workflow bundles with the matching SDK.
- A workflow can call
  `await ctx.step.sendToShard("index", {queue:"search", shardKey:"tenant-A", body:{id}})`.
  This requires a claimed project with multiple shards and a configured signed queue
  webhook. The selected shard acknowledges enqueue. Its consumer receives
  `{key, instance, step, shardKey, body}` in the message body. Persist `key` with the
  consumer's local writes to deduplicate retries. A remote enqueue can survive a
  lost reply or failed local checkpoint. Reconcile failures with a compensating step.
  There is no cross-hub commit or implied completion of remote work.

## Consistency, retries and recovery

Keep related tables in the global hub. For a single coherent screen use one
`useLiveSnapshot` from `andromedus/react` or `client.querySnapshot` for a one-shot read.

```ts
const { data } = useLiveSnapshot(
  { balance: api.accounts.balance, history: api.accounts.history, summary: api.accounts.summary },
  { balance: { id }, history: { id }, summary: { id } }
)
```

Up to 16 queries share one read set, replay positions and cache entry. A conflicting
read retries the group. Separate hooks, external storage and other hubs have independent
timelines. A cached snapshot can be stale during reconnect. Refetch when replay expires.
Apply optimistic changes to the whole view if multiple fields must change together.

Persist a random operation ID **before** sending
`client.mutationWithId(operationId, api.tasks.create, args)`. Reuse the same ID,
verified identity, path and arguments after a dropped response, including across tabs.
Within 24 hours a matching receipt returns the committed result. Different arguments
or paths conflict. Unauthenticated callers share one scope. Reconcile with application
data after expiry or restore before resubmitting. The explicit-ID method does not
create a persistent local journal by itself.

The hub commits row writes, change log, invalidations, receipt and local scheduling
intents together. A failed transaction schedules nothing. Alarm registration follows
commit. Hosted job, queue and workflow acknowledgements share the write transaction.
A stale delivery lease aborts the transaction. The console can retry a failed job
with its original dispatcher and access level. Confirm the job ID and reconcile
any external effects before retrying. Registration failures retry immediately
and on the next RPC. A cold start checks for missing or late alarms, including an
existing preview expiry alarm. A persistent outage can delay delivery until another
request or restart. Database conflicts can retry up to
three times. A deploy during execution can return conflict. Retry a mutation with
the same ID. External calls, file writes and remote enqueue can survive failure.
Use durable deduplication for external effects even when sending a provider key.

## Release inspection

The CLI prepares frontend assets before activating the schema, backend code,
environment and schedules together in SQLite. The frontend then switches separately.
The frontend can still be old after activation, a seed failure or a network error.
Use backward-compatible schemas, inspect both versions and retry from trusted source.

```sh
npx andromedus release inspect --app --environment dev --json
# Only after checking both releases and approving the change
npx andromedus release rollback --app --environment dev --confirm "$ACTIVE_BACKEND_RELEASE"
```

Use `backend.release` from inspection. One previous backend is retained across
distinct versions with unchanged variables and ownership class. The top-level deploy
version is authoritative, including for older manifests that omitted it. Rollback checks
the table definitions and revalidates the bundle and bindings. It cannot prove
application-level compatibility. Paired rollback checks both recorded backend
versions and switches the backend first. If the frontend switch fails, inspect
both again. Without `--app`, only the backend changes. Data, files, in-flight
effects and queued work are preserved. Take separate data snapshots when needed.
Reissue provider grants for the new release.

## Provider configuration for operators

No provider calls are enabled by default. Anonymous deployments, queries and
mutations cannot call providers. The parent Worker accepts `LIVE_GRANTS` as JSON.

```json
[{"project":"project-id","release":"opaque-release-id","path":"workers:process",
  "payer":"approved-account","models":["approved-model"],"email":true,
  "payerDailyCents":200,"dailyCents":100,"subjectCents":20,"maxCents":5}]
```

Each attempt reserves maxCents before dispatch against UTC daily project and
subject counters and a separate payer object in the same LIVE_HUB namespace.
Use the same project and subject limits on all grants for a project. A shared
payer requires the same explicit payerDailyCents across its projects. For a
single project this defaults to dailyCents. The lowest observed payer cap holds
until UTC midnight. Independent Worker namespaces have separate budgets.
Background calls share the null subject. A release loses access on redeploy.
The operator must verify payer consent, enforce hard service quotas and choose
conservative upper bounds.

Supply either a trusted `LIVE_PROVIDER` service binding or the Worker **secret**
`LIVE_PROVIDER_ACCOUNTS` with a JSON array of project and payer records.
The service binding takes precedence. It receives POST /ai or /email with project,
release, path, subject, operation, input, payer and maxCents and returns
`{"value":"...","chargedCents":1}`. The optional charge must be a whole number
from zero through maxCents. Only report an actual charge for this attempt.
Confirmed amounts allow unused reservations to be returned. Failures, direct
accounts and unconfirmed amounts retain the maximum. Settlement across objects
is conservative and can leave unused allowance reserved after an interruption.
Traces distinguish providerReservedCents and providerChargedCents. Confirmed
charges are adapter reports. Reconcile invoices separately. Enforce pricing,
recipient policy and deduplication in the adapter.

For direct accounts match `project` and `payer`. Set `durango` with key, model and
ceilingCents or `futuremail` with key, verified from, recipients array and
ceilingCents. Use dedicated capped credentials. The built-in clients pin destinations,
disable redirects and send a stable idempotency header. The chat request caps output
at 512 tokens. Recheck the configured worst-case charge before enabling a model.
Provider acceptance of the header and actual costs require separate verification.
App code never receives account credentials.

## Reproduce locally

Install dependencies in sdk and runtime with Bun. From the source root run

```sh
(cd sdk && bun run build)
(cd runtime && node scripts/smoke-functions.mjs && node scripts/mossbell.mjs)
```

The first trial uses local workerd, a test provider and a local queue receiver.
The second installs starter dependencies, builds with Vite, simulates provisioning
and claim and exercises preview, diagnostics, owner redeploy and paired rollback.
Neither trial calls live billing, publishes packages or changes a live project.

### Browse before creating a guest

Use `createAppAuth({ project, publishableKey, mode: "lazy" })` and call
`connect()` to restore an existing session. On the first action that needs
identity, await `auth.signInAsGuest()` if no session exists and guests are
enabled. Supply your trusted `runtimeUrl` for a self-hosted API.

Group up to 16 public queries in one authenticated request. Each handler
must enforce its own permissions using the authenticated context.

```ts
const { profile, library } = await auth.querySnapshot(
  { profile: api.players.me, library: api.games.mine },
  { profile: {}, library: { limit: 20 } },
);
```

The snapshot rejects a missing session or a session change during the request.
