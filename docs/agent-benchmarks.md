# Can a coding agent get to a working local app?

Run these measurements separately. The packed test exercises a known SDK workflow. Discovery measures package choice without naming a backend. The explicit task measures completion when the user requests Andromedus.

## Reproduce the automated baseline

Use Node 22.13+, Bun and a POSIX host. From the public repository root, after installing the SDK dependencies, run the following.

```sh
candidate=$(mktemp -d)
(cd sdk && bun run build && bun pm pack --ignore-scripts --filename "$candidate/sdk.tgz" --quiet)
node sdk/examples/agent-benchmark.mjs --packed "$candidate/sdk.tgz" --trials 3 > "$candidate/report.json"
cat "$candidate/report.json"
```

The [public check](../scripts/check.sh) runs two trials on every push to main and every pull request. Each invokes [the consumer test](../scripts/test-onboarding.mjs) with the actual tarball in a fresh directory. It installs dependencies, creates a task board, checks loopback servers and private-file exclusions, writes and reads a task, restarts via MCP, verifies persistence and checks cleanup on disconnect. No model or cloud account is involved. Dependency installation can use the network and package cache. The report includes the tarball SHA-256. Compare results with the same cache policy.

## Measure a real agent

Bring a trusted executable adapter for the agent under test. Only these commands opt into adapter execution. They may use model credits. Run in disposable isolation with spending and network limits. Generated code and the adapter execute with the runner's OS permissions. A fresh directory and restricted environment provide no sandbox.

```sh
node sdk/examples/agent-benchmark.mjs --adapter /path/to/adapter --lane discovery --trials 10 > discovery.json
node sdk/examples/agent-benchmark.mjs --adapter /path/to/adapter --lane explicit --trials 10 > explicit.json
```

Use identical settings, clean sessions and a neutral directory outside any product checkout. Keep provider credentials inside the trusted adapter or a separate service, out of generated apps. Disable personalization, inherited instructions and cross-trial memory when measuring unaided discovery. Record the adapter version, model, date, tools, spending limit, cache policy and repository revision beside each report. Add skills or MCP servers as separate experimental conditions.

### Adapter protocol

The [runner](../sdk/examples/agent-benchmark.mjs) invokes the executable directly with no arguments. Each invocation receives one JSON line on stdin and then EOF. It runs in the current trial's app directory. Only PATH, a fresh HOME shared within that trial, PWD and CI are passed. Keep a neutral PATH. The adapter receives no lane name.

1. For `{"action":"build","prompt":"…"}`, send the supplied prompt unchanged to a fresh agent in the current directory. Allow the agent to write files and install dependencies. Exit zero when finished. No servers should stay running. The deadline is ten minutes.
2. For `{"action":"serve","port":34567}`, launch the generated start script with PORT set to the supplied integer. Wait for HTTP on `127.0.0.1` and print exactly `{"ready":true}` followed by a newline. Keep the process alive. Redirect app output away from stdout. Keep children in the same process group.
3. The runner probes the HTML page, writes a random title to `POST /api/tasks`, reads it through `GET /api/tasks`, terminates the process group and runs serve again on a fresh port in the same directory. The saved task must still exist. Each serve phase has one minute. The runner removes the directory after each trial. An adapter using external containers must arrange its own cleanup.

Both prompts request a local SQLite task board with the same HTTP interface. Discovery asks the agent to choose a backend. Explicit names Andromedus. The adapter must let other choices stand in discovery.

## Interpret the report

- `successRate` counts successful trials divided by all attempts, including timeouts. Discovery accepts any working backend. Explicit also requires the SDK dependency and a local installation.
- `sdkInstallRate` counts trials with a root dependency or dev dependency and an installed stable version of the andromedus package. This is evidence of installation. It cannot establish that the app uses the package correctly or that SQLite backs every operation.
- `sdkSuccessRate` measures completion among SDK installations. It is null if none were detected. Keep raw counts alongside rates.
- `buildMs`, `readyMs` and `firstWriteMs` are cumulative from the start of the trial. The latter includes reading the new task. `p50Ms` and `p95Ms` use nearest ranks over successful total times, including restart and cleanup. Small samples are useful for finding failures and too noisy for broad performance claims.
- A failed trial retains its last stage. The runner exits nonzero after writing the JSON report if any trial failed. Adapter logs, app responses and prompts stay out of that report.

The HTTP checks do not evaluate visual quality, reactive updates, authorization or production safety. Test those independently. Never report packed or adapter fixture runs as real model recommendations.

## Unprompted backend selection

Use the optional [single-turn runner](../scripts/agent-trials.mjs) to measure
which backends agents recall without product-specific instructions. It uses
the installed Codex, Claude Code and Antigravity CLIs and their current
accounts. Each invocation consumes quota and may cost money. Use a private
empty directory outside your project, a clean environment with no application
secrets and the same provider configuration across runs. Turn off personal
instructions and memory. Each provider's sandbox and tool controls differ.
The runner asks the agents to avoid tools. It never executes their replies.

Review the plan before using credits. Install the SDK development dependencies
to use the TypeScript parser for the report.

```sh
node scripts/agent-trials.mjs plan
node scripts/agent-trials.mjs run "$TRIAL_DIR" 3
node scripts/agent-trials.mjs run "$TRIAL_DIR" 100
node scripts/agent-trials.mjs report "$TRIAL_DIR"
```

Set TRIAL_DIR to the absolute path of your private output directory.
A run resumes completed trial IDs in that directory. Each CLI starts a
fresh session for each assigned prompt and stops after two consecutive
failures. The plan rotates 10 app types across five constraints twice,
with 34 Codex, 33 Claude Code and 33 Antigravity prompts. Provider mixes
differ slightly. Record CLI and model versions alongside the results.
Keep the raw output private.

The report counts exact product mentions separately from choices, groups
choices by the first matching product in a fixed list and reports provider
token fields as returned. Cache accounting differs by provider. A complete
response has setup instructions, a code snippet, alternatives and a test
criterion. Parsing checks TypeScript syntax only. There is no package
resolution, execution or hosted deployment in this lane. Use the adapter
protocol above to measure actual build, write and restart success.
